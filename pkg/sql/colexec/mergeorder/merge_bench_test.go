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

package mergeorder

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
)

// BenchmarkMergeRuns merges 92,672 rows in sorted runs of a key and the sort
// column, like the result of TPC-H Q11. The values are shuffled over the runs,
// or each run holds one range of them.
func BenchmarkMergeRuns(b *testing.B) {
	const total = 92672
	for _, typ := range []types.Type{
		types.New(types.T_decimal256, 47, 2), types.T_int64.ToType(), types.T_varchar.ToType(),
	} {
		for _, runs := range []int{2, 32, 512} {
			for _, ranged := range []bool{false, true} {
				name := fmt.Sprintf("%s/runs=%d/ranged=%v", typ.Oid, runs, ranged)
				b.Run(name, func(b *testing.B) { benchmarkMergeRuns(b, typ, total, runs, ranged) })
			}
		}
	}
}

func benchmarkMergeRuns(b *testing.B, typ types.Type, total, runs int, ranged bool) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	rng := rand.New(rand.NewSource(1))
	values := make([]int, total)
	for i := range values {
		values[i] = 100000000 + i*7
	}
	if !ranged {
		rng.Shuffle(total, func(i, j int) { values[i], values[j] = values[j], values[i] })
	}
	rows := total / runs
	source := make([]*batch.Batch, runs)
	for run := range source {
		part := values[run*rows : (run+1)*rows]
		slices.Sort(part)
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
		bat.Vecs[1] = vector.NewVec(typ, proc.Mp())
		for i, value := range part {
			require.NoError(b, vector.AppendFixed(bat.Vecs[0], int32(i), false, proc.Mp()))
			var err error
			switch typ.Oid {
			case types.T_decimal256:
				err = vector.AppendFixed(bat.Vecs[1], types.Decimal256{B0_63: uint64(value)}, false, proc.Mp())
			case types.T_int64:
				err = vector.AppendFixed(bat.Vecs[1], int64(value), false, proc.Mp())
			default:
				err = vector.AppendBytes(bat.Vecs[1], []byte(fmt.Sprintf("a longer common prefix %d", value)), false, proc.Mp())
			}
			require.NoError(b, err)
		}
		bat.SetRowCount(rows)
		source[run] = bat
	}
	specs := []*plan.OrderBySpec{{Expr: newExpression(1, typ.Oid)}}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		op := &MergeOrder{OrderBySpecs: specs}
		input := make([]*batch.Batch, runs)
		for i, bat := range source {
			dup, err := bat.Dup(proc.Mp())
			require.NoError(b, err)
			input[i] = dup
		}
		op.AppendChild(colexec.NewMockOperator().WithBatchs(input))
		require.NoError(b, op.Prepare(proc))
		b.StartTimer()
		got := 0
		for {
			result, err := vm.Exec(op, proc)
			require.NoError(b, err)
			if result.Batch != nil {
				got += result.Batch.RowCount()
			}
			if result.Status == vm.ExecStop {
				break
			}
		}
		b.StopTimer()
		require.Equal(b, rows*runs, got)
		op.Children[0].Free(proc, false, nil)
		op.Free(proc, false, nil)
		b.StartTimer()
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows*runs), "ns/row")
	for _, bat := range source {
		bat.Clean(proc.Mp())
	}
}
