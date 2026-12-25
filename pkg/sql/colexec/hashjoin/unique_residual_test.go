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

package hashjoin

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// A join on a unique build key checks its residual once per probe chunk. The
// probe here has more rows than one output batch, with build misses and NULL
// residual inputs, so an output batch fills in the middle of a chunk and the
// join resumes it with the residuals it already computed.
func TestHashJoinUniqueKeyResidualPerChunk(t *testing.T) {
	const probeRows, buildKeys, present = 10_000, 1000, 900
	probeKey, probeVal := make([]int32, probeRows), make([]int32, probeRows)
	probeNull := make([]uint64, 0)
	for i := range probeRows {
		probeKey[i], probeVal[i] = int32(i%buildKeys), int32(i%7)
		if i%13 == 0 {
			probeNull = append(probeNull, uint64(i))
		}
	}
	buildKey, buildVal := make([]int32, present), make([]int32, present)
	for k := range present {
		buildKey[k], buildVal[k] = int32(k), int32(k%5)
	}
	isNull := func(i int) bool { _, found := slices.BinarySearch(probeNull, uint64(i)); return found }

	for _, joinType := range []plan.Node_JoinType{plan.Node_INNER, plan.Node_LEFT, plan.Node_SEMI, plan.Node_ANTI} {
		t.Run(joinType.String(), func(t *testing.T) {
			var want []string
			for i := range probeRows {
				key := int(probeKey[i])
				found := key < present
				holds := found && !isNull(i) && probeVal[i] >= buildVal[key]
				switch {
				case joinType == plan.Node_SEMI && holds, joinType == plan.Node_ANTI && !holds:
					want = append(want, fmt.Sprint(i))
				case joinType == plan.Node_INNER && holds, joinType == plan.Node_LEFT && holds:
					want = append(want, fmt.Sprint(i, buildVal[key]))
				case joinType == plan.Node_LEFT:
					want = append(want, fmt.Sprint(i, "null"))
				}
			}

			typ := types.T_int32.ToType()
			result := []colexec.ResultPos{{Rel: 0, Pos: 2}}
			if joinType == plan.Node_INNER || joinType == plan.Node_LEFT {
				result = append(result, colexec.ResultPos{Rel: 1, Pos: 1})
			}
			tc := newTestCase(t, []types.Type{typ, typ}, result,
				[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			tc.arg.JoinType = joinType
			tc.arg.LeftTypes = []types.Type{typ, typ, typ}
			tc.arg.HashOnPK, tc.barg.HashOnPK = true, true
			ge, err := function.GetFunctionByName(context.Background(), ">=", []types.Type{typ, typ})
			require.NoError(t, err)
			col := func(rel, pos int32) *plan.Expr {
				return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)},
					Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
			}
			tc.arg.NonEqCond = &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{Obj: ge.GetEncodedOverloadID(), ObjName: ">="},
				Args: []*plan.Expr{col(0, 1), col(1, 1)},
			}}}

			ids := make([]int32, probeRows)
			for i := range ids {
				ids[i] = int32(i)
			}
			probe := batch.NewWithSize(3)
			probe.Vecs[0] = testutil.MakeInt32Vector(probeKey, nil, tc.proc.Mp())
			probe.Vecs[1] = testutil.MakeInt32Vector(probeVal, probeNull, tc.proc.Mp())
			probe.Vecs[2] = testutil.MakeInt32Vector(ids, nil, tc.proc.Mp())
			probe.SetRowCount(probeRows)
			build := batch.NewWithSize(2)
			build.Vecs[0] = testutil.MakeInt32Vector(buildKey, nil, tc.proc.Mp())
			build.Vecs[1] = testutil.MakeInt32Vector(buildVal, nil, tc.proc.Mp())
			build.SetRowCount(present)
			defer func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				freeTestChildren(tc.arg)
				tc.barg.Free(tc.proc, false, nil)
				freeTestChildren(tc.barg)
				probe.Clean(tc.proc.Mp())
				build.Clean(tc.proc.Mp())
				tc.proc.Free()
				tc.cancel()
				require.Zero(t, tc.proc.Mp().CurrNB())
			}()
			resetChildrenWithBatch(tc.arg, probe)
			resetHashBuildChildrenWithBatch(tc.barg, build)
			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.NoError(t, tc.barg.Prepare(tc.proc))
			_, err = vm.Exec(tc.barg, tc.proc)
			require.NoError(t, err)

			var got []string
			batches := 0
			for {
				res, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				batches++
				out := res.Batch
				for r := range out.RowCount() {
					id := vector.GetFixedAtNoTypeCheck[int32](out.Vecs[0], r)
					if len(out.Vecs) == 1 {
						got = append(got, fmt.Sprint(id))
					} else if out.Vecs[1].IsNull(uint64(r)) {
						got = append(got, fmt.Sprint(id, "null"))
					} else {
						got = append(got, fmt.Sprint(id, vector.GetFixedAtNoTypeCheck[int32](out.Vecs[1], r)))
					}
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			require.Equal(t, want, got)
			if joinType == plan.Node_LEFT {
				require.Greater(t, batches, 1, "the output fills a batch before the probe ends")
			}
		})
	}
}
