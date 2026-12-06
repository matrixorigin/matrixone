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
	"math/rand"
	"slices"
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

// residualNotEqual is col 0 of the probe <> col 0 of the build, the shape of
// TPC-H Q21's l_suppkey <> l1.l_suppkey.
func residualNotEqual(t *testing.T, typ types.Type) *plan.Expr {
	fr, err := function.GetFunctionByName(context.Background(), "<>", []types.Type{typ, typ})
	require.NoError(t, err)
	col := func(rel int32) *plan.Expr {
		return &plan.Expr{
			Typ:  plan.Type{Id: int32(typ.Oid)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: 0}},
		}
	}
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Args: []*plan.Expr{col(0), col(1)},
			Func: &plan.ObjectRef{Obj: fr.GetEncodedOverloadID(), ObjName: "<>"},
		}},
	}
}

// TestRightExistentialResidualPairsMatchReference checks the batched residual
// path of RIGHT SEMI / RIGHT ANTI against a row-by-row reference: duplicate
// keys, NULL keys and NULL residual inputs, several probe batches, and more
// candidate pairs per batch than one residual evaluation takes.
func TestRightExistentialResidualPairsMatchReference(t *testing.T) {
	typ := types.T_int32.ToType()
	const keys, buildRows, probeBatches, probeRows = 300, 3000, 3, 4000
	rnd := rand.New(rand.NewSource(33934))
	type row struct {
		payload, key int32
		payloadNull  bool
		keyNull      bool
	}
	gen := func(n int) []row {
		rows := make([]row, n)
		for i := range rows {
			rows[i] = row{
				payload:     rnd.Int31n(4),
				key:         rnd.Int31n(keys),
				payloadNull: rnd.Intn(10) == 0,
				keyNull:     rnd.Intn(50) == 0,
			}
		}
		return rows
	}
	build := gen(buildRows)
	probes := make([][]row, probeBatches)
	for i := range probes {
		probes[i] = gen(probeRows)
	}
	// Reference: a build row qualifies when some probe row has the same
	// non-NULL key and a different non-NULL payload.
	qualifies := make([]bool, len(build))
	for i, b := range build {
		for _, batchRows := range probes {
			for _, p := range batchRows {
				if !b.keyNull && !p.keyNull && b.key == p.key &&
					!b.payloadNull && !p.payloadNull && b.payload != p.payload {
					qualifies[i] = true
				}
			}
		}
	}

	for _, join := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		t.Run(join.String(), func(t *testing.T) {
			tc := newTestCase(t, []types.Type{typ, typ},
				[]colexec.ResultPos{colexec.NewResultPos(1, 1), colexec.NewResultPos(1, 0)},
				[][]*plan.Expr{{newExpr(1, typ)}, {newExpr(1, typ)}})
			tc.arg.JoinType, tc.arg.IsRightJoin = join, true
			tc.arg.NonEqCond = residualNotEqual(t, typ)
			require.True(t, tc.arg.marksBuildByResidualPairs())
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
			mp := tc.proc.Mp()
			makeBatch := func(rows []row) *batch.Batch {
				bat := batch.NewWithSize(2)
				payload, key := make([]int32, len(rows)), make([]int32, len(rows))
				payloadNulls, keyNulls := make([]bool, len(rows)), make([]bool, len(rows))
				for i, r := range rows {
					payload[i], key[i] = r.payload, r.key
					payloadNulls[i], keyNulls[i] = r.payloadNull, r.keyNull
				}
				bat.Vecs[0] = vector.NewVec(typ, mp)
				bat.Vecs[1] = vector.NewVec(typ, mp)
				require.NoError(t, vector.AppendFixedList(bat.Vecs[0], payload, payloadNulls, mp))
				require.NoError(t, vector.AppendFixedList(bat.Vecs[1], key, keyNulls, mp))
				bat.SetRowCount(len(rows))
				return bat
			}
			resetHashBuildChildrenWithBatch(tc.barg, makeBatch(build))
			probeBats := make([]*batch.Batch, len(probes))
			for i, rows := range probes {
				probeBats[i] = makeBatch(rows)
			}
			freeTestChildren(tc.arg)
			tc.arg.Children = nil
			tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs(probeBats))

			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.NoError(t, tc.barg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(t, err)
			type out struct{ key, payload int32 }
			var got []out
			for {
				r, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				if r.Batch == nil {
					break
				}
				k := vector.MustFixedColWithTypeCheck[int32](r.Batch.Vecs[0])
				p := vector.MustFixedColWithTypeCheck[int32](r.Batch.Vecs[1])
				for i := range r.Batch.RowCount() {
					o := out{key: k[i], payload: p[i]}
					if r.Batch.Vecs[0].IsNull(uint64(i)) {
						o.key = -1
					}
					if r.Batch.Vecs[1].IsNull(uint64(i)) {
						o.payload = -1
					}
					got = append(got, o)
				}
			}
			var want []out
			for i, b := range build {
				if qualifies[i] == (join == plan.Node_SEMI) {
					o := out{key: b.key, payload: b.payload}
					if b.keyNull {
						o.key = -1
					}
					if b.payloadNull {
						o.payload = -1
					}
					want = append(want, o)
				}
			}
			cmp := func(a, b out) int {
				if a.key != b.key {
					return int(a.key - b.key)
				}
				return int(a.payload - b.payload)
			}
			slices.SortFunc(got, cmp)
			slices.SortFunc(want, cmp)
			require.NotEmpty(t, want)
			require.Equal(t, want, got)
		})
	}
}
