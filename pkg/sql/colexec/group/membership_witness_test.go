// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package group

import (
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestMembershipWitnessRawSpill(t *testing.T) {
	// A positive value below 10K is Group's deterministic group-count test
	// injection. Split once batches include many cold keys; no byte pressure.
	for _, spill := range []int64{0, 512} {
		t.Run(fmt.Sprint(spill), func(t *testing.T) {
			proc := testutil.NewProcess(t)
			inputs := make([]*batch.Batch, 10)
			exact := map[[3]int32]int64{}
			for b := range inputs {
				in := batch.NewWithSize(2)
				inputs[b] = in
				in.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
				in.Vecs[1] = vector.NewVec(types.T_date.ToType(), proc.Mp())
				for i := range 1024 {
					x, y := int32(i%2), int32(i%4)
					nul := i%127 == 0
					if i%5 == 0 {
						x = int32(20000 + b*1024 + i)
					}
					if b >= 2 && i%3 == 0 {
						y = 90000 + int32(i)
					}
					key := [3]int32{x, y, 0}
					if nul {
						key = [3]int32{0, y, 1}
					}
					exact[key]++
					require.NoError(t, vector.AppendFixed(in.Vecs[0], x, nul, proc.Mp()))
					require.NoError(t, vector.AppendFixed(in.Vecs[1], types.Date(y), false, proc.Mp()))
				}
				in.SetRowCount(1024)
			}
			child := colexec.NewMockOperator().WithBatchs(inputs)
			g := newGroupOp(proc, []*plan.Expr{colExpr(0, types.T_int32), colExpr(1, types.T_date)},
				[]aggexec.AggFuncExecExpression{countStarLiteralAgg()})
			g.MembershipThreshold = 5
			g.MembershipKeyIndex = 0
			g.SpillMem = spill
			if spill > 0 {
				g.GroupingFlag = []bool{true, true}
			}
			g.AppendChild(child)
			accounting := installGroupTestAllocation(t, g, proc, 128<<20)
			t.Cleanup(func() {
				g.Free(proc, false, nil)
				finalizeGroupTestAllocation(t, g, accounting)
				child.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			require.NoError(t, g.Prepare(proc))
			require.NotNil(t, g.membership)
			want, got := map[[2]int32]bool{}, map[[2]int32]bool{}
			for pair, c := range exact {
				if c >= 5 {
					want[[2]int32{pair[0], pair[2]}] = true
				}
			}
			var fed int64
			for {
				r, err := vm.Exec(g, proc)
				require.NoError(t, err)
				if r.Batch == nil {
					break
				}
				for i := 0; i < r.Batch.RowCount(); i++ {
					c := vector.GetFixedAtNoTypeCheck[int64](r.Batch.Vecs[2], i)
					fed += c
					if c < 5 {
						continue
					}
					key := [2]int32{vector.GetFixedAtNoTypeCheck[int32](r.Batch.Vecs[0], i), 0}
					if r.Batch.Vecs[0].IsNull(uint64(i)) {
						key = [2]int32{0, 1}
					}
					got[key] = true
				}
			}
			require.Equal(t, want, got)
			require.Less(t, fed, int64(10240), "prove that actual rows were dropped")
			if spill > 0 {
				require.Positive(t, g.OpAnalyzer.GetOpStats().ExtraStats["GroupSpillReloadBuckets"])
			}
			g.Reset(proc, false, nil)
			require.Nil(t, g.membership)
		})
	}
}
