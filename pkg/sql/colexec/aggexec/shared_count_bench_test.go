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

package aggexec

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BenchmarkSharedCountFill measures, per input row, what a group operator
// runs for two lists over three DECIMAL(15,2) columns:
//   - "avgs": COUNT(*) and SUM(x), AVG(x) of each column, whose AVGs are
//     finished from SUM(x) and COUNT(x);
//   - "counts": COUNT(*) and COUNT(x) of each column.
//
// "shared" is the run the operator now makes (PlanGroupAggregates): one
// count of rows, and for each column only its NULL rows. "unshared" is the
// same run with each COUNT(x) counting its rows itself, as before. Fills are
// of hashmap.UnitLimit rows over groups in a random order; "plain" columns
// have no NULLs, "nullable" ones a NULL every 17th row.
func BenchmarkSharedCountFill(b *testing.B) {
	const rows, columns = 8192, 3
	typ := types.New(types.T_decimal64, 15, 2)
	agg := func(id int64, column int) AggFuncExecExpression {
		return MakeAggFunctionExpression(id, false, groupPlanColumn(column, typ), nil)
	}
	lists := []struct {
		name string
		aggs []AggFuncExecExpression
	}{
		{"avgs", []AggFuncExecExpression{
			agg(AggIdOfCountStar, 0),
			agg(AggIdOfSum, 0), agg(AggIdOfAvg, 0),
			agg(AggIdOfSum, 1), agg(AggIdOfAvg, 1),
			agg(AggIdOfSum, 2), agg(AggIdOfAvg, 2),
		}},
		{"counts", []AggFuncExecExpression{
			agg(AggIdOfCountStar, 0), agg(AggIdOfCountColumn, 0), agg(AggIdOfCountColumn, 1), agg(AggIdOfCountColumn, 2),
		}},
	}
	for _, list := range lists {
		shared := PlanGroupAggregates(list.aggs, groupPlanRepeatable).Run
		unshared := make([]AggFuncExecExpression, len(shared))
		for i, expr := range shared {
			unshared[i] = expr
			if expr.aggID == AggIdOfCountNullRows {
				unshared[i].aggID = AggIdOfCountColumn
			}
		}
		for _, mode := range []string{"plain", "nullable"} {
			for _, groups := range []int{1, 4, 256, 8192} {
				for _, kind := range []struct {
					name string
					run  []AggFuncExecExpression
				}{{"shared", shared}, {"unshared", unshared}} {
					name := fmt.Sprintf("%s/%s/groups=%d/%s", list.name, mode, groups, kind.name)
					b.Run(name, func(b *testing.B) {
						benchmarkRunFill(b, kind.run, typ, columns, rows, groups, mode == "nullable")
					})
				}
			}
		}
	}
}

func benchmarkRunFill(b *testing.B, run []AggFuncExecExpression, typ types.Type, columns, rows, groups int, nullable bool) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	inputs := make([]*vector.Vector, columns)
	for c := range inputs {
		inputs[c] = vector.NewVec(typ, mp)
		defer inputs[c].Free(mp)
		for row := range rows {
			if err := vector.AppendFixed(inputs[c], types.Decimal64(row%1000+c), nullable && (row+c)%17 == 0, mp); err != nil {
				b.Fatal(err)
			}
		}
	}
	execs := make([]AggFuncExec, len(run))
	args := make([][]*vector.Vector, len(run))
	for i, expr := range run {
		exec, err := MakeGroupAgg(mp, expr.aggID, false, nil, nil, typ)
		if err != nil {
			b.Fatal(err)
		}
		defer exec.Free()
		if err := exec.GroupGrow(groups); err != nil {
			b.Fatal(err)
		}
		execs[i] = exec
		args[i] = []*vector.Vector{inputs[expr.argExpressions[0].GetCol().ColPos]}
	}
	ids := make([]uint64, rows)
	seed := uint64(1)
	for i := range ids {
		seed = seed*6364136223846793005 + 1442695040888963407
		ids[i] = (seed>>33)%uint64(groups) + 1
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for offset := 0; offset < rows; offset += hashmap.UnitLimit {
			part := ids[offset:min(offset+hashmap.UnitLimit, rows)]
			for i, exec := range execs {
				if err := exec.BatchFill(offset, part, args[i]); err != nil {
					b.Fatal(err)
				}
			}
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(rows), "ns/row")
}
