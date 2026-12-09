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
	"math/rand"
	"sort"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

// residualRow is one row of the test tables: (payload, key), either may be NULL.
type residualRow struct {
	payload, key int32
	payloadNull  bool
	keyNull      bool
}

// TestRightExistentialResidualBatches checks RIGHT SEMI / RIGHT ANTI with a
// residual (left.payload <> right.payload, as TPC-H Q21's l3.l_suppkey <>
// l1.l_suppkey) against a nested-loop reference. It covers NULL keys and
// payloads, one key with more build rows than a pair batch, several probe
// batches, unique build keys (HashOnPK) and a reset between generations.
func TestRightExistentialResidualBatches(t *testing.T) {
	typ := types.T_int32.ToType()
	for _, join := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		for _, hashOnPK := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/pk=%v", join, hashOnPK), func(t *testing.T) {
				tc := newTestCase(t, []types.Type{typ, typ}, []colexec.ResultPos{colexec.NewResultPos(1, 0), colexec.NewResultPos(1, 1)},
					[][]*plan.Expr{{newExpr(1, typ)}, {newExpr(1, typ)}})
				tc.arg.JoinType, tc.arg.IsRightJoin, tc.arg.HashOnPK = join, true, hashOnPK
				tc.arg.NonEqCond = residualNotEqual(t, typ)
				defer func() {
					tc.arg.Reset(tc.proc, false, nil)
					tc.barg.Reset(tc.proc, false, nil)
					tc.arg.Free(tc.proc, false, nil)
					freeTestChildren(tc.arg)
					tc.barg.Free(tc.proc, false, nil)
					freeTestChildren(tc.barg)
					tc.proc.Free()
					tc.cancel()
					require.Zero(t, tc.proc.Mp().CurrNB())
				}()
				rng := rand.New(rand.NewSource(7))
				for generation := 0; generation < 2; generation++ {
					var build, probe []residualRow
					if hashOnPK {
						for k := 0; k < 3000; k++ {
							build = append(build, residualRow{payload: int32(rng.Intn(4)), key: int32(k), payloadNull: rng.Intn(9) == 0})
						}
					} else {
						// Key 0 has more build rows than one pair batch.
						for i := 0; i < colexec.DefaultBatchSize+300; i++ {
							build = append(build, residualRow{payload: int32(rng.Intn(3)), key: 0})
						}
						for i := 0; i < 5000; i++ {
							build = append(build, residualRow{payload: int32(rng.Intn(4)), key: int32(1 + rng.Intn(1500)),
								payloadNull: rng.Intn(9) == 0, keyNull: rng.Intn(40) == 0})
						}
					}
					for i := 0; i < 12000; i++ {
						key := int32(rng.Intn(3200))
						if !hashOnPK && rng.Intn(50) == 0 {
							key = 0
						}
						probe = append(probe, residualRow{payload: int32(rng.Intn(4)), key: key,
							payloadNull: rng.Intn(9) == 0, keyNull: rng.Intn(40) == 0})
					}
					resetHashBuildChildrenWithBatch(tc.barg, residualBatch(t, tc, build))
					probeBats := []*batch.Batch{residualBatch(t, tc, probe[:5000]), residualBatch(t, tc, probe[5000:])}
					freeTestChildren(tc.arg)
					tc.arg.Children = nil
					tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs(probeBats))
					require.NoError(t, tc.arg.Prepare(tc.proc))
					require.NoError(t, tc.barg.Prepare(tc.proc))
					_, err := vm.Exec(tc.barg, tc.proc)
					require.NoError(t, err)

					var got []string
					for {
						r, err := vm.Exec(tc.arg, tc.proc)
						require.NoError(t, err)
						// The probe takes the batched path for this join.
						require.True(t, tc.arg.ctr.probeResidualMarks)
						if r.Batch == nil {
							break
						}
						for i := 0; i < r.Batch.RowCount(); i++ {
							got = append(got, residualRowString(r.Batch, i))
						}
					}
					want := residualReference(build, probe, join == plan.Node_SEMI)
					sort.Strings(got)
					require.Equal(t, want, got, "generation %d", generation)
					tc.arg.Reset(tc.proc, false, nil)
					tc.barg.Reset(tc.proc, false, nil)
					tc.proc.GetMessageBoard().Reset()
				}
			})
		}
	}
}

// residualNotEqual is left.col0 <> right.col0.
func residualNotEqual(t *testing.T, typ types.Type) *plan.Expr {
	fr, err := function.GetFunctionByName(context.Background(), "<>", []types.Type{typ, typ})
	require.NoError(t, err)
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(typ.Oid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: 0}}}
	}
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: fr.GetEncodedOverloadID(), ObjName: "<>"},
			Args: []*plan.Expr{col(0), col(1)},
		}},
	}
}

func residualBatch(t *testing.T, tc joinTestCase, rows []residualRow) *batch.Batch {
	typ := types.T_int32.ToType()
	bat := batch.NewWithSize(2)
	for i := range 2 {
		bat.Vecs[i] = vector.NewVec(typ, tc.proc.Mp())
	}
	for _, r := range rows {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], r.payload, r.payloadNull, tc.proc.Mp()))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], r.key, r.keyNull, tc.proc.Mp()))
	}
	bat.SetRowCount(len(rows))
	return bat
}

func residualRowString(bat *batch.Batch, i int) string {
	s := ""
	for _, v := range bat.Vecs {
		if v.GetNulls().Contains(uint64(i)) {
			s += "N,"
		} else {
			s += fmt.Sprintf("%d,", vector.GetFixedAtNoTypeCheck[int32](v, i))
		}
	}
	return s
}

// residualReference returns the build rows that have (semi) or lack (anti) a
// probe row with an equal non-NULL key and a payload <> theirs, both non-NULL.
func residualReference(build, probe []residualRow, semi bool) []string {
	var out []string
	for _, b := range build {
		matched := false
		if !b.keyNull && !b.payloadNull {
			for _, p := range probe {
				if !p.keyNull && p.key == b.key && !p.payloadNull && p.payload != b.payload {
					matched = true
					break
				}
			}
		}
		if matched == semi {
			s := ""
			if b.payloadNull {
				s += "N,"
			} else {
				s += fmt.Sprintf("%d,", b.payload)
			}
			if b.keyNull {
				s += "N,"
			} else {
				s += fmt.Sprintf("%d,", b.key)
			}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}
