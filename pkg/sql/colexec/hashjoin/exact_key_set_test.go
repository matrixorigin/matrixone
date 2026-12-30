// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashjoin

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestExactKeySetEligibility(t *testing.T) {
	typ := types.T_int32.ToType()
	for _, test := range []struct {
		name   string
		change func(*HashJoin)
	}{
		{"nonunique", func(j *HashJoin) { j.HashOnPK = false }},
		{"outer", func(j *HashJoin) { j.JoinType = plan.Node_LEFT }},
		{"anti", func(j *HashJoin) { j.JoinType = plan.Node_ANTI }},
		{"right semi", func(j *HashJoin) { j.JoinType = plan.Node_SEMI; j.IsRightJoin = true }},
		{"shuffle", func(j *HashJoin) { j.IsShuffle = true }},
		{"payload", func(j *HashJoin) { j.ResultCols[0].Rel = 1 }},
		{"residual", func(j *HashJoin) { j.NonEqCond = newExpr(0, typ) }},
		{"count", func(j *HashJoin) { j.EmitCompressedRowCount = true }},
		{"filter", func(j *HashJoin) { j.RuntimeFilterSpecs = []*plan.RuntimeFilterSpec{{}} }},
		{"type", func(j *HashJoin) { j.EqConds[1][0] = newExpr(0, types.T_int64.ToType()) }},
		{"composite", func(j *HashJoin) {
			for i := range j.EqConds {
				j.EqConds[i] = append(j.EqConds[i], newExpr(1, typ))
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			j := &HashJoin{JoinType: plan.Node_INNER, HashOnPK: true, ResultCols: []colexec.ResultPos{{Rel: 0, Pos: 0}}, EqConds: [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}}
			require.True(t, j.CanProbeExactKeySet(nil))
			test.change(j)
			require.False(t, j.CanProbeExactKeySet(nil))
		})
	}
}

func TestExactKeySetJoin(t *testing.T) {
	for _, kind := range []plan.Node_JoinType{plan.Node_INNER, plan.Node_SEMI} {
		t.Run(kind.String(), func(t *testing.T) {
			typ := types.T_int32.ToType()
			tc := newTestCase(t, []types.Type{typ}, []colexec.ResultPos{{Rel: 0, Pos: 1}}, [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			j, h := tc.arg, tc.barg
			j.LeftTypes = append(j.LeftTypes, typ)
			j.JoinType, j.NonEqCond, j.HashOnPK = kind, nil, true
			h.NeedBatches, h.NeedAllocateSels, h.HashOnPK = false, false, true
			require.True(t, j.CanProbeExactKeySet(nil))
			t.Cleanup(func() {
				j.Free(tc.proc, false, nil)
				h.Free(tc.proc, false, nil)
				freeTestChildren(j)
				freeTestChildren(h)
				tc.proc.Free()
				tc.cancel()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			// Leave the scan out altogether. Probe misses must still be rejected
			// when a scan has retired its optional filter.
			for _, shape := range []string{"dense", "sparse", "scalar", "null", "dense"} {
				sparse := shape == "sparse"
				func() {
					d, _ := runtimefilter.NewLocalDomain(types.T_int32, 1000, 1, 1, 1e6)
					require.NotNil(t, d)
					defer d.Close()
					d.PlanBitmap()
					d.PlanExactKeySet()
					h.LocalDomain = d
					buildKeys := []int32{1, 7, 9, 5}
					if sparse {
						buildKeys[3] = math.MinInt32
					}
					build := makeInt32Batch(tc.proc, buildKeys)
					build.Vecs[0].SetNull(1)
					keys := make([]int32, colexec.DefaultBatchSize+401)
					ids := make([]int32, len(keys))
					var want []int32
					for i := range keys {
						keys[i] = 1
						ids[i] = int32(i)
						if i%101 == 0 {
							keys[i] = 7
						}
						if i%137 == 0 {
							keys[i] = 4
						}
						if keys[i] == 1 && i != 257 {
							want = append(want, int32(i))
						}
					}
					probe := makeInt32Batch(tc.proc, keys)
					probe.Vecs[0].SetNull(257)
					if shape == "scalar" || shape == "null" {
						probe.Vecs[0].Free(tc.proc.Mp())
						if shape == "null" {
							probe.Vecs[0] = vector.NewConstNull(typ, 1, tc.proc.Mp())
							want = nil
						} else {
							scalar, err := vector.NewConstFixed(typ, int32(1), 1, tc.proc.Mp())
							require.NoError(t, err)
							probe.Vecs[0] = scalar
							want = ids
						}
					}
					payload := vector.NewVec(typ, tc.proc.Mp())
					probe.Vecs = append(probe.Vecs, payload)
					require.NoError(t, vector.AppendFixedList(payload, ids, nil, tc.proc.Mp()))
					resetChildrenWithBatch(j, probe)
					resetHashBuildChildrenWithBatch(h, build)
					defer tc.proc.GetMessageBoard().Reset()
					defer h.Reset(tc.proc, false, nil)
					defer j.Reset(tc.proc, false, nil)
					require.NoError(t, j.Prepare(tc.proc))
					require.NoError(t, h.Prepare(tc.proc))
					_, err := vm.Exec(h, tc.proc)
					require.NoError(t, err)
					require.Equal(t, !sparse, h.OpAnalyzer.GetOpStats().ExtraStats["HashBuildExactKeySet"] == 1)
					var got []int32
					for {
						result, err := vm.Exec(j, tc.proc)
						require.NoError(t, err)
						if result.Batch == nil {
							break
						}
						require.LessOrEqual(t, result.Batch.RowCount(), colexec.DefaultBatchSize)
						got = append(got, vector.MustFixedColNoTypeCheck[int32](result.Batch.Vecs[0])...)
					}
					require.Equal(t, want, got)
				}()
			}
		})
	}
}
