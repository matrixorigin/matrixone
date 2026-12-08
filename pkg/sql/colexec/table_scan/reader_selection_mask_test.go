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

package table_scan

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// The reader's Select path returns the kept rows as a mask composed over the
// predicate chain (a later predicate sees only the survivors). It keeps the
// same rows as the Apply path, which shrinks the batch and returns a list,
// for partial, all-true and all-false predicates over NULLs.
func TestSelectReaderFilterMaskMatchesApply(t *testing.T) {
	intType := types.T_int32.ToType()
	chains := map[string][][2]any{
		"one-partial":        {{">", int32(300)}},
		"three-partial":      {{">", int32(100)}, {"<", int32(900)}, {">", int32(300)}},
		"all-true-in-middle": {{">", int32(100)}, {"<", int32(5000)}, {"<", int32(700)}},
		"all-true":           {{">", int32(-1)}},
		"none-after-partial": {{">", int32(500)}, {"<", int32(200)}},
		"const-true":         {{"const", true}, {">", int32(300)}},
		"const-false-later":  {{">", int32(300)}, {"const", false}},
		"const-null-first":   {{"null", nil}, {">", int32(300)}},
	}
	for name, chain := range chains {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(int64(len(name))))
			const rows = 3000
			values := make([]int32, rows)
			nulls := make([]bool, rows)
			for i := range values {
				values[i] = int32(rng.Intn(1000))
				nulls[i] = rng.Intn(11) == 0
			}
			run := func(useSelect bool) ([]int64, bool) {
				proc := testutil.NewProc(t)
				var exprs []*pbplan.Expr
				boolType := types.T_bool.ToType()
				for _, p := range chain {
					switch p[0] {
					case "const", "null":
						v, _ := p[1].(bool)
						exprs = append(exprs, &pbplan.Expr{
							Typ:  plan.MakePlan2Type(&boolType),
							Expr: &pbplan.Expr_Lit{Lit: &pbplan.Literal{Isnull: p[0] == "null", Value: &pbplan.Literal_Bval{Bval: v}}},
						})
					default:
						exprs = append(exprs, lateTestCompare(t, p[0].(string), 0, p[1].(int32)))
					}
				}
				scan := &TableScan{
					Attrs:       []string{"a"},
					Types:       []pbplan.Type{plan.MakePlan2Type(&intType)},
					FilterExprs: exprs,
				}
				require.NoError(t, scan.Prepare(proc))
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(intType, scan.mp(proc))
				for i, v := range values {
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], v, nulls[i], scan.mp(proc)))
				}
				bat.SetRowCount(rows)
				var kept []int64
				var all bool
				if useSelect {
					res, err := scan.selectReaderFilter(proc, bat, []int{0})
					require.NoError(t, err)
					require.Equal(t, rows, bat.RowCount(), "Select does not shrink its input")
					all = res.All
					if !all {
						require.NotNil(t, res.Mask)
						require.Nil(t, res.Sels)
						require.Equal(t, int64(rows), res.Mask.Len())
						kept = res.RowList(nil)
					}
				} else {
					res, err := scan.applyReaderFilter(proc, bat, []int{0})
					require.NoError(t, err)
					all = res.All
					kept = res.RowList(nil)
				}
				bat.Clean(scan.mp(proc))
				scan.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.GetMPool().CurrNB())
				return kept, all
			}
			gotRows, gotAll := run(true)
			wantRows, wantAll := run(false)
			require.Equal(t, wantAll, gotAll)
			if len(wantRows) == 0 {
				require.Empty(t, gotRows)
			} else {
				require.Equal(t, wantRows, gotRows)
			}
		})
	}
}

// One scan filters a sequence of blocks of different sizes through a chain
// whose later predicates read the refilled survivor batch. Every block keeps
// exactly the rows where all predicates hold, the survivors come from the
// process pool and are never charged to the statement's account, and Free
// returns everything, to the process pool or to the statement's account.
func TestSelectReaderFilterReusesSurvivorsAcrossBlocks(t *testing.T) {
	intType := types.T_int32.ToType()
	for _, accounted := range []bool{false, true} {
		t.Run(fmt.Sprintf("accounted=%t", accounted), func(t *testing.T) {
			proc := testutil.NewProc(t)
			scan := &TableScan{
				Attrs: []string{"a", "b"},
				Types: []pbplan.Type{plan.MakePlan2Type(&intType), plan.MakePlan2Type(&intType)},
				FilterExprs: []*pbplan.Expr{
					lateTestCompare(t, ">", 0, 300),
					lateTestCompare(t, "<", 1, 700),
					lateTestCompare(t, "<", 0, 900),
				},
			}
			pool := proc.Mp()
			if accounted {
				registry, err := mpool.NewAllocationAccountRegistry(1, 32)
				require.NoError(t, err)
				account, err := registry.Open(1 << 24)
				require.NoError(t, err)
				t.Cleanup(func() {
					require.Zero(t, account.Snapshot().Used)
					_, _, err := registry.CompleteTerminal(account)
					require.NoError(t, err)
				})
				pool, err = proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
				require.NoError(t, err)
				scan.OutputAllocation = pool
			}
			require.NoError(t, scan.Prepare(proc))
			rng := rand.New(rand.NewSource(7))
			for _, rows := range []int{8192, 1000, 3, 4096, 0, 8192} {
				bat := batch.NewWithSize(2)
				bat.Vecs[0] = vector.NewVec(intType, pool)
				bat.Vecs[1] = vector.NewVec(intType, pool)
				var want []int64
				for i := 0; i < rows; i++ {
					a, b := int32(rng.Intn(1000)), int32(rng.Intn(1000))
					aNull, bNull := rng.Intn(13) == 0, rng.Intn(17) == 0
					require.NoError(t, vector.AppendFixed(bat.Vecs[0], a, aNull, pool))
					require.NoError(t, vector.AppendFixed(bat.Vecs[1], b, bNull, pool))
					if !aNull && !bNull && a > 300 && b < 700 && a < 900 {
						want = append(want, int64(i))
					}
				}
				bat.SetRowCount(rows)
				res, err := scan.selectReaderFilter(proc, bat, []int{0, 1})
				require.NoError(t, err)
				if survivors := scan.ctr.selection.survivorMP; survivors != nil {
					require.Same(t, proc.Mp(), survivors, "rows=%d: survivors come from the process pool", rows)
				}
				require.Zero(t, scan.ctr.selection.survivors.RowCount(), "rows=%d: the survivor batch is cleared past the chain", rows)
				var got []int64
				if res.All {
					for i := 0; i < rows; i++ {
						got = append(got, int64(i))
					}
				} else {
					got = res.RowList(nil)
				}
				if len(want) == 0 {
					require.Empty(t, got, "rows=%d", rows)
				} else {
					require.Equal(t, want, got, "rows=%d", rows)
				}
				bat.Clean(pool)
			}
			scan.Free(proc, false, nil)
			proc.Free()
			require.Zero(t, proc.GetMPool().CurrNB())
		})
	}
}

// The reader materializes a block's output through the scan's allocation
// after the filter callback returns. An output filling the rest of the
// account is admitted after every block's chain: the survivors are the
// chain's scratch in the process pool and are never charged to the account. A first block every predicate keeps sizes the filter executors'
// results, which the scan keeps across blocks, without gathering survivors;
// the output fills what is left after it.
func TestSelectReaderFilterAdmitsOutputAfterTheChain(t *testing.T) {
	intType := types.T_int32.ToType()
	proc := testutil.NewProc(t)
	const limit, rows = 1 << 20, 8192
	registry, err := mpool.NewAllocationAccountRegistry(1, 32)
	require.NoError(t, err)
	account, err := registry.Open(limit)
	require.NoError(t, err)
	allocation, err := proc.Mp().WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	scan := &TableScan{
		Attrs: []string{"a", "b"},
		Types: []pbplan.Type{plan.MakePlan2Type(&intType), plan.MakePlan2Type(&intType)},
		FilterExprs: []*pbplan.Expr{
			lateTestCompare(t, ">", 0, 300),
			lateTestCompare(t, "<", 1, 700),
			lateTestCompare(t, "<", 0, 900),
		},
		OutputAllocation: allocation,
	}
	require.NoError(t, scan.Prepare(proc))
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(intType, allocation)
	bat.Vecs[1] = vector.NewVec(intType, allocation)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], int32((i*7919)%1000), false, allocation))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], int32((i*104729)%1000), false, allocation))
	}
	bat.SetRowCount(rows)
	kept := batch.NewWithSize(2)
	kept.Vecs[0] = vector.NewVec(intType, allocation)
	kept.Vecs[1] = vector.NewVec(intType, allocation)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(kept.Vecs[0], int32(500), false, allocation))
		require.NoError(t, vector.AppendFixed(kept.Vecs[1], int32(500), false, allocation))
	}
	kept.SetRowCount(rows)
	res, err := scan.selectReaderFilter(proc, kept, []int{0, 1})
	require.NoError(t, err)
	require.True(t, res.All)
	used := account.Snapshot().Used

	for block := 0; block < 3; block++ {
		res, err := scan.selectReaderFilter(proc, bat, []int{0, 1})
		require.NoError(t, err)
		require.False(t, res.All)
		require.NotZero(t, res.Count(rows))
		output, err := allocation.Alloc(int(limit-used), true)
		require.NoError(t, err, "block %d: the output is admitted after the chain", block)
		allocation.Free(output)
	}

	bat.Clean(allocation)
	kept.Clean(allocation)
	scan.Free(proc, false, nil)
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	proc.Free()
}
