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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BenchmarkBitOrGroupPaths measures BIT_OR's per-batch paths as Group drives
// them: BatchFill in UnitLimit work units, BatchMerge of a partial, Flush.
func BenchmarkBitOrGroupPaths(b *testing.B) {
	const rows, groups = 8192, 1024
	for _, tc := range []struct {
		name string
		typ  types.Type
	}{
		{"int64", types.T_int64.ToType()},
		{"binary8", types.New(types.T_binary, 8, 0)},
	} {
		mp := mpool.MustNewZero()
		input := vector.NewVec(tc.typ, mp)
		for i := 0; i < rows; i++ {
			if tc.typ.Oid == types.T_int64 {
				_ = vector.AppendFixed(input, int64(i*7919), false, mp)
			} else {
				v := []byte{byte(i), byte(i >> 8), 1, 2, 3, 4, 5, 6}
				_ = vector.AppendBytes(input, v, false, mp)
			}
		}
		gs := make([]uint64, rows)
		for i := range gs {
			gs[i] = uint64(i*31%groups) + 1
		}
		identity := make([]uint64, hashmap.UnitLimit)
		args := []*vector.Vector{input}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				exec, _ := MakeAgg(mp, AggIdOfBitOr, false, tc.typ)
				partial, _ := MakeAgg(mp, AggIdOfBitOr, false, tc.typ)
				_ = exec.GroupGrow(groups)
				_ = partial.GroupGrow(groups)
				for start := 0; start < rows; start += hashmap.UnitLimit {
					_ = exec.BatchFill(start, gs[start:start+hashmap.UnitLimit], args)
					_ = partial.BatchFill(start, gs[start:start+hashmap.UnitLimit], args)
				}
				for start := 0; start < groups; start += hashmap.UnitLimit {
					for g := range identity {
						identity[g] = uint64(start + g + 1)
					}
					_ = exec.BatchMerge(partial, start, identity)
				}
				res, _ := exec.Flush()
				for _, v := range res {
					v.Free(mp)
				}
				exec.Free()
				partial.Free()
			}
		})
		input.Free(mp)
	}
}
