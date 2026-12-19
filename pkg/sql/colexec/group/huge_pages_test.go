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

package group

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func liveMappings() int {
	n, _ := mpool.MappedRegions()
	return n
}

// distinctKeyBatches returns batches of rows distinct, sparse BIGINT keys in
// column 1 (sparse, so the keys leave the direct index for the hash table),
// beside an INT column 0 for COUNT(*).
func distinctKeyBatches(t *testing.T, proc *process.Process, rows int) []*batch.Batch {
	var bats []*batch.Batch
	for start := 0; start < rows; start += 8192 {
		n := min(8192, rows-start)
		count := vector.NewVec(types.T_int32.ToType(), proc.Mp())
		keys := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for i := range n {
			require.NoError(t, vector.AppendFixed(count, int32(1), false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(keys, int64(start+i)*7919, false, proc.Mp()))
		}
		bat := batch.NewWithSize(2)
		bat.Vecs[0], bat.Vecs[1] = count, keys
		bat.SetRowCount(n)
		bats = append(bats, bat)
	}
	return bats
}

// With enable_huge_pages on, the GROUP BY hash table's large cell blocks are
// mapped, and they are unmapped when the operator finishes or is canceled;
// without it, nothing is mapped.
func TestGroupHugePagesReleasedOnEveryExit(t *testing.T) {
	if mpool.HugePageSize() == 0 {
		t.Skip("no transparent huge pages on this host")
	}
	for _, exit := range []string{"off", "finish", "canceled"} {
		t.Run(exit, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == process.EnableHugePagesVariable && exit != "off" {
					return int8(1), nil
				}
				return int8(0), nil
			})
			baseCtx := proc.Ctx
			ctx, cancel := context.WithCancel(baseCtx)
			defer cancel()
			proc.Ctx = ctx
			base := liveMappings()

			child := colexec.NewMockOperator().WithBatchs(distinctKeyBatches(t, proc, 300_000))
			child.WithEndOfDataCallback(func() {
				if exit == "off" {
					require.Equal(t, base, liveMappings())
				} else {
					require.Greater(t, liveMappings(), base, "the built table holds mapped blocks")
				}
				if exit == "canceled" {
					cancel()
				}
			})
			g := newGroupOp(proc, []*plan.Expr{colExpr(1, types.T_int64)},
				[]aggexec.AggFuncExecExpression{countStarAgg()})
			g.AppendChild(child)
			require.NoError(t, g.Prepare(proc))

			result, err := vm.Exec(g, proc)
			if exit == "canceled" {
				require.ErrorIs(t, err, context.Canceled)
				require.Greater(t, liveMappings(), base, "the built table holds mapped blocks")
				g.Free(proc, true, err)
				child.Free(proc, true, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, base, liveMappings(), "hash table released before first final result")
				groups := 0
				for result.Batch != nil && result.Status != vm.ExecStop {
					groups += result.Batch.RowCount()
					result, err = vm.Exec(g, proc)
					require.NoError(t, err)
				}
				require.Equal(t, 300_000, groups)
				g.Reset(proc, false, nil)
				g.Free(proc, false, nil)
				child.Free(proc, false, nil)
			}
			require.Equal(t, base, liveMappings())
			proc.Ctx = baseCtx
			proc.Free()
		})
	}
}
