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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestAdjacentUniqueLookupsUseObservedHits(t *testing.T) {
	for _, mode := range []string{"selective", "all-match", "overlapping", "reversal", "child reversal", "payload"} {
		t.Run(mode, func(t *testing.T) {
			typ := types.T_int32.ToType()
			ts := []types.Type{typ, typ, typ}
			cols := []colexec.ResultPos{colexec.NewResultPos(0, 0), colexec.NewResultPos(0, 1), colexec.NewResultPos(0, 2)}
			keys := func(at int32) [][]*plan.Expr { return [][]*plan.Expr{{newExpr(at, typ)}, {newExpr(0, typ)}} }
			inner := newTestCase(t, ts, cols, keys(0))
			outer := newTestCaseWithMPool(t, inner.proc.Mp(), ts, cols, keys(1))
			if mode == "payload" {
				inner.arg.ResultCols = append(cols, colexec.NewResultPos(1, 1), colexec.NewResultPos(1, 2))
				outer.arg.LeftTypes = append(ts, typ, typ)
			}
			p := inner.proc
			in := make([]*batch.Batch, 4)
			var want, got []int32
			for n := range in {
				const rows = hashmap.UnitLimit*6 + 13
				var a, b, id [rows]int32
				var nulls []uint64
				for i := range rows {
					a[i] = int32((i + n) % 400)
					b[i] = int32((i*7 + n) % 207)
					if mode == "payload" {
						a[i] %= 300 // child hits; parent starts selective and ends dense
					}
					if mode == "all-match" || (mode == "payload" && n == len(in)-1) {
						b[i] = 0
					}
					if mode == "overlapping" {
						// Parent hits 60%, less than the child. Their overlap
						// makes verifying survivors too expensive to switch.
						b[i] = 99
						if i%5 < 3 {
							b[i] = 0
						}
					}
					id[i] = int32(n*rows + i)
					if mode == "reversal" && n > 0 {
						if i < hashmap.UnitLimit {
							a[i], b[i] = 0, 99 // child alone hits
						} else {
							a[i], b[i] = 301, 0 // parent alone hits
						}
					}
					if mode == "child reversal" && n > 0 {
						b[i] = 99
						if i%4 == 0 {
							b[i] = 0
						}
						a[i] = 0
						if i >= hashmap.UnitLimit {
							a[i] = 301
						}
					}
					if i%17 == 0 {
						nulls = append(nulls, uint64(i))
					} else if a[i] < 300 && b[i] < 7 {
						want = append(want, id[i])
					}
				}
				x := batch.NewWithSize(3)
				x.Vecs[0] = testutil.MakeInt32Vector(a[:], nulls, p.Mp())
				x.Vecs[1] = testutil.MakeInt32Vector(b[:], nil, p.Mp())
				x.Vecs[2] = testutil.MakeInt32Vector(id[:], nil, p.Mp())
				x.SetRowCount(rows)
				in[n] = x
			}
			child := colexec.NewMockOperator().WithBatchs(in)
			inner.arg.AppendChild(child)
			outer.arg.AppendChild(inner.arg)
			for i, tc := range []joinTestCase{inner, outer} {
				j, h := tc.arg, tc.barg
				j.JoinType = plan.Node_INNER
				j.NonEqCond = nil
				j.HashOnPK = true
				h.HashOnPK = true
				h.NeedBatches = mode == "payload" && i == 0
				h.NeedAllocateSels = false
				count := 300
				if i == 1 {
					count = 7
				}
				build := make([]int32, count)
				for k := range build {
					build[k] = int32(k)
				}
				bat := makeInt32Batch(p, build)
				if h.NeedBatches {
					bat.Vecs = append(bat.Vecs, testutil.MakeInt32Vector(build, nil, p.Mp()), testutil.MakeInt32Vector(build, nil, p.Mp()))
				}
				resetHashBuildChildrenWithBatch(h, bat)
				require.NoError(t, h.Prepare(p))
				require.NoError(t, j.Prepare(p))
				_, err := vm.Exec(h, p)
				require.NoError(t, err)
			}
			defer func() {
				for _, tc := range []joinTestCase{outer, inner} {
					tc.arg.Free(p, false, nil)
					tc.barg.Free(p, false, nil)
					tc.barg.GetChildren(0).Free(p, false, nil)
					tc.cancel()
				}
				child.Free(p, false, nil)
				p.GetMessageBoard().Reset()
				outer.proc.Free()
				p.Free()
				require.Zero(t, p.Mp().CurrNB())
			}()
			// The child can borrow a sibling lookup and the parent can lend
			// one. Both need iterators even if a bitmap would fit.
			require.False(t, inner.arg.CanProbeExactKeySet(outer.arg))
			require.False(t, outer.arg.CanProbeExactKeySet(nil))
			pruned := false
			for {
				r, err := vm.Exec(outer.arg, p)
				require.NoError(t, err)
				require.Nil(t, inner.arg.siblingLookup.borrow)
				if x := outer.arg.siblingLookup.payload; x != nil && x.active {
					// After the first sample all child output should survive.
					pruned = pruned || (r.Batch != nil && r.Batch.RowCount() == outer.arg.siblingLookup.inputRows)
					require.Nil(t, x.inputs[0])
				}
				if r.Batch == nil {
					break
				}
				got = append(got, vector.MustFixedColNoTypeCheck[int32](r.Batch.Vecs[2])...)
			}
			require.Equal(t, want, got)
			require.Equal(t, mode == "payload", pruned)
			if pruned {
				require.False(t, outer.arg.siblingLookup.payload.active)
			}
			require.Equal(t, mode == "selective", inner.arg.siblingLookup.prefer)
			require.Nil(t, inner.arg.siblingLookup.parent)
		})
	}
}
