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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// sumOfColumn is SUM over column pos of type typ.
func sumOfColumn(tb testing.TB, pos int32, typ types.Type) aggexec.AggFuncExecExpression {
	f, err := function.GetFunctionByName(context.Background(), "sum", []types.Type{typ})
	if err != nil {
		tb.Fatal(err)
	}
	return aggexec.MakeAggFunctionExpression(
		f.GetEncodedOverloadID(), false, []*plan.Expr{colExprWithType(pos, typ)}, nil)
}

// sumInputBatch is a batch of rows from start: a group key (INT, ndv values,
// 0 for a scalar SUM) and a column of typ with value(row) in each row.
func sumInputBatch(tb testing.TB, proc *process.Process, typ types.Type, start, rows, ndv int, value func(row int) any) *batch.Batch {
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	bat.Vecs[1] = vector.NewVec(typ, proc.Mp())
	for row := start; row < start+rows; row++ {
		if err := vector.AppendFixed(bat.Vecs[0], int32(row*7919%max(ndv, 1)), false, proc.Mp()); err != nil {
			tb.Fatal(err)
		}
		if err := vector.AppendAny(bat.Vecs[1], value(row), false, proc.Mp()); err != nil {
			tb.Fatal(err)
		}
	}
	bat.SetRowCount(rows)
	return bat
}

// runSumOperator runs a group operator, scalar or grouped by column 0, over
// the batches and hands each result batch to observe, if any.
func runSumOperator(proc *process.Process, ndv int, agg aggexec.AggFuncExecExpression, batches []*batch.Batch, observe func(*batch.Batch)) error {
	var groupBy []*plan.Expr
	if ndv > 0 {
		groupBy = []*plan.Expr{colExpr(0, types.T_int32)}
	}
	child := colexec.NewMockOperator().WithBatchs(batches)
	// The batches belong to the caller: the mock must not clean them.
	defer child.ResetBatchs()
	g := newGroupOp(proc, groupBy, []aggexec.AggFuncExecExpression{agg})
	g.AppendChild(child)
	defer g.Free(proc, false, nil)
	if err := g.Prepare(proc); err != nil {
		return err
	}
	for {
		result, err := vm.Exec(g, proc)
		if err != nil {
			return err
		}
		if result.Status == vm.ExecStop || result.Batch == nil {
			return nil
		}
		if observe != nil {
			observe(result.Batch)
		}
	}
}

// BenchmarkGroupOperatorSum measures SUM per input row through the group
// operator, the path a query takes: a scalar SUM and a SUM grouped by a key
// of 4 or 256 values, over batches of 8192 rows or the 8- and 1-row batches
// a selective filter leaves. Every iteration prepares, fills and flushes an
// operator over 1M rows (64K rows for the small batches).
func BenchmarkGroupOperatorSum(b *testing.B) {
	args := []struct {
		typ   types.Type
		value func(row int) any
	}{
		{types.T_int16.ToType(), func(row int) any { return int16(row % 1000) }},
		{types.T_int32.ToType(), func(row int) any { return int32(row % 1000) }},
		{types.T_int64.ToType(), func(row int) any { return int64(row % 1000) }},
		{types.T_uint32.ToType(), func(row int) any { return uint32(row % 1000) }},
		{types.T_uint64.ToType(), func(row int) any { return uint64(row % 1000) }},
		{types.T_float64.ToType(), func(row int) any { return float64(row%1000) / 4 }},
		{types.New(types.T_decimal64, 15, 2), func(row int) any { return types.Decimal64(row % 1000) }},
	}
	for _, arg := range args {
		for _, ndv := range []int{0, 4, 256} {
			for _, size := range []int{8192, 8, 1} {
				name := fmt.Sprintf("%s/groups=%d/batch=%d", arg.typ.String(), ndv, size)
				if ndv == 0 {
					name = fmt.Sprintf("%s/scalar/batch=%d", arg.typ.String(), size)
				}
				b.Run(name, func(b *testing.B) {
					proc := testutil.NewProcess(b)
					defer proc.Free()
					rows := 1 << 20
					if size < 8192 {
						rows = 1 << 16
					}
					// At least 64 distinct batches, and enough for one-row
					// batches to reach every group, repeated.
					distinct := make([]*batch.Batch, min(max(64, ndv), rows/size))
					for i := range distinct {
						distinct[i] = sumInputBatch(b, proc, arg.typ, i*size, size, ndv, arg.value)
						defer distinct[i].Clean(proc.Mp())
					}
					batches := make([]*batch.Batch, rows/size)
					for i := range batches {
						batches[i] = distinct[i%len(distinct)]
					}
					agg := sumOfColumn(b, 1, arg.typ)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if err := runSumOperator(proc, ndv, agg, batches, nil); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(rows), "ns/row")
				})
			}
		}
	}
}
