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
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func fillByteStepBatches(tb testing.TB, exec AggFuncExec, groups []uint64, input *vector.Vector) {
	tb.Helper()
	for start := 0; start < len(groups); start += hashmap.UnitLimit {
		end := min(start+hashmap.UnitLimit, len(groups))
		require.NoError(tb, exec.BatchFill(start, groups[start:end], []*vector.Vector{input}))
	}
}

func BenchmarkBytesMinMaxStep(b *testing.B) {
	const width = 512
	for _, rows := range []int{8192, 16384} {
		for _, isMin := range []bool{true, false} {
			for _, constant := range []bool{true, false} {
				operation, inputKind := "max", "nonconstant"
				if isMin {
					operation = "min"
				}
				if constant {
					inputKind = "constant"
				}
				b.Run(fmt.Sprintf("N=%d/%s/%s", rows, operation, inputKind), func(b *testing.B) {
					const groupCount = 8
					mp := mpool.MustNewZero()
					b.Cleanup(func() { require.Zero(b, mp.CurrNB()) })
					typ := types.New(types.T_varbinary, width, 0)
					var input *vector.Vector
					if constant {
						var err error
						input, err = vector.NewConstBytes(typ, bytes.Repeat([]byte{'0'}, width), rows, mp)
						require.NoError(b, err)
					} else {
						input = vector.NewVec(typ, mp)
						for row := 0; row < rows; row++ {
							value := bytes.Repeat([]byte{'0'}, width)
							binary.BigEndian.PutUint64(value[width-8:], uint64(row+1))
							require.NoError(b, vector.AppendBytes(input, value, false, mp))
						}
					}
					b.Cleanup(func() { input.Free(mp) })
					groups := make([]uint64, rows)
					want := make([][]byte, groupCount)
					for row := range groups {
						groups[row] = uint64(row%groupCount) + 1
						inputRow := row
						if constant {
							inputRow = 0
						}
						value := input.GetBytesAt(inputRow)
						group := int(groups[row] - 1)
						if want[group] == nil ||
							(isMin && bytes.Compare(value, want[group]) < 0) ||
							(!isMin && bytes.Compare(value, want[group]) > 0) {
							want[group] = bytes.Clone(value)
						}
					}
					id := AggIdOfMax
					if isMin {
						id = AggIdOfMin
					}
					exec := makeMinMaxExec(mp, id, isMin, typ)
					b.Cleanup(exec.Free)
					require.NoError(b, exec.GroupGrow(groupCount))
					fillByteStepBatches(b, exec, groups, input)
					b.ReportAllocs()
					b.ResetTimer()
					for iteration := 0; iteration < b.N; iteration++ {
						fillByteStepBatches(b, exec, groups, input)
					}
					b.StopTimer()
					results, err := exec.Flush()
					require.NoError(b, err)
					require.Len(b, results, 1)
					b.Cleanup(func() { results[0].Free(mp) })
					for group := 0; group < groupCount; group++ {
						require.Equal(b, want[group], results[0].GetBytesAt(group))
					}
				})
			}
		}
	}
}

func BenchmarkBitOpBytesStep(b *testing.B) {
	const width = 511
	for _, rows := range []int{8192, 16384} {
		for _, tc := range []struct {
			name      string
			id        int64
			fill      byte
			absorbing byte
			absorbAt  int
			neutral   byte
			want      byte
		}{
			{name: "and_absorbing_first", id: AggIdOfBitAnd, fill: 0xff, absorbing: 0x00, absorbAt: 0, neutral: 0xff, want: 0x00},
			{name: "and_absorbing_last", id: AggIdOfBitAnd, fill: 0xff, absorbing: 0x00, absorbAt: -1, neutral: 0xff, want: 0x00},
			{name: "or_absorbing_first", id: AggIdOfBitOr, fill: 0x00, absorbing: 0xff, absorbAt: 0, neutral: 0x00, want: 0xff},
			{name: "or_absorbing_last", id: AggIdOfBitOr, fill: 0x00, absorbing: 0xff, absorbAt: -1, neutral: 0x00, want: 0xff},
			{name: "xor_non_absorbing", id: AggIdOfBitXor, fill: 0x55, absorbing: 0x00, absorbAt: -2, neutral: 0x00, want: 0x00},
		} {
			b.Run(fmt.Sprintf("N=%d/%s", rows, tc.name), func(b *testing.B) {
				mp := mpool.MustNewZero()
				b.Cleanup(func() { require.Zero(b, mp.CurrNB()) })
				typ := types.New(types.T_varbinary, width, 0)
				input := vector.NewVec(typ, mp)
				b.Cleanup(func() { input.Free(mp) })
				absorbAt := tc.absorbAt
				if absorbAt == -1 {
					absorbAt = rows - 1
				}
				for row := 0; row < rows; row++ {
					fill := tc.fill
					if row == absorbAt {
						fill = tc.absorbing
					}
					require.NoError(b, vector.AppendBytes(input, bytes.Repeat([]byte{fill}, width), false, mp))
				}
				exec := makeBitAggExec(mp, tc.id, typ)
				b.Cleanup(exec.Free)
				require.NoError(b, exec.GroupGrow(1))
				vectors := []*vector.Vector{input}
				require.NoError(b, exec.BulkFill(0, vectors))
				state := exec.(*groupAggExec).state[0].vecs[0]
				neutral := bytes.Repeat([]byte{tc.neutral}, width)
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					b.StopTimer()
					copy(state.GetBytesAt(0), neutral)
					b.StartTimer()
					require.NoError(b, exec.BulkFill(0, vectors))
				}
				b.StopTimer()
				results, err := exec.Flush()
				require.NoError(b, err)
				require.Len(b, results, 1)
				b.Cleanup(func() { results[0].Free(mp) })
				require.Equal(b, bytes.Repeat([]byte{tc.want}, width), results[0].GetBytesAt(0))
			})
		}
	}
}
