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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// The AVG benchmarks compare, in one binary, what the group operator ran for
// a query before AVG was finished from SUM and COUNT ("before": the query's
// aggregates as they are) with what it runs now ("after": PlanGroupAggregates).
// The queries are AVG(x) ("avg") and SUM(x), AVG(x) ("sum,avg") over
// DECIMAL(15,2), DECIMAL(18,2), DECIMAL(25,2), SMALLINT, INT, BIGINT and
// DOUBLE, on a column with no NULLs
// ("plain") or a NULL every 17th row ("nullable"). Executors come from the
// constructors the operator uses: MakeSingleGroupAgg without GROUP BY
// ("groups=1"), MakeGroupAgg otherwise. Each fill of hashmap.UnitLimit rows
// is preflighted and then filled for every aggregate, as the operator does.

const avgBenchRows = 8192

type avgBenchShape struct {
	name   string
	groups int
	order  string
}

var avgBenchShapes = []avgBenchShape{
	{"groups=1", 1, "random"}, {"groups=4", 4, "random"}, {"groups=32", 32, "random"},
	{"groups=256", 256, "random"}, {"groups=8192", 8192, "random"}, {"groups=1048576", 1 << 20, "random"},
	{"groups=4/runs", 4, "runs"}, {"groups=256/sorted", 256, "sorted"}, {"groups=8192/runs", 8192, "runs"},
}

var avgBenchTypes = []types.Type{
	types.New(types.T_decimal64, 15, 2), types.New(types.T_decimal64, 18, 2), types.New(types.T_decimal128, 25, 2),
	types.T_int16.ToType(), types.T_int32.ToType(), types.T_int64.ToType(), types.T_float64.ToType(),
}

type avgBenchCase struct {
	typ   types.Type
	mode  string
	shape avgBenchShape
	query string
	kind  string
	plan  GroupAggregates
}

func (c avgBenchCase) name() string {
	typ := c.typ.String()
	if c.typ.Oid.IsDecimal() {
		typ += fmt.Sprintf("(%d,%d)", c.typ.Width, c.typ.Scale)
	}
	return typ + "/" + c.mode + "/" + c.shape.name + "/" + c.query + "/" + c.kind
}

// avgBenchCases runs fn for every type, column, shape, query and kind.
func avgBenchCases(b *testing.B, fn func(b *testing.B, c avgBenchCase)) {
	for _, typ := range avgBenchTypes {
		arg := []*plan.Expr{{
			Typ:  plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
		}}
		queries := []struct {
			name string
			aggs []AggFuncExecExpression
		}{
			{"avg", []AggFuncExecExpression{MakeAggFunctionExpression(AggIdOfAvg, false, arg, nil)}},
			{"sum,avg", []AggFuncExecExpression{
				MakeAggFunctionExpression(AggIdOfSum, false, arg, nil), MakeAggFunctionExpression(AggIdOfAvg, false, arg, nil),
			}},
		}
		for _, mode := range []string{"plain", "nullable"} {
			for _, shape := range avgBenchShapes {
				for _, query := range queries {
					// AVG alone over a type whose SUM has no count-free executor
					// runs as it is: then before and after are the same.
					after := PlanGroupAggregates(query.aggs, func(*plan.Expr) bool { return true })
					for _, kind := range []struct {
						name string
						plan GroupAggregates
					}{{"before", GroupAggregates{Run: query.aggs}}, {"after", after}} {
						c := avgBenchCase{typ: typ, mode: mode, shape: shape, query: query.name, kind: kind.name, plan: kind.plan}
						b.Run(c.name(), func(b *testing.B) { fn(b, c) })
					}
				}
			}
		}
	}
}

// avgBenchInput is a column of avgBenchRows values of typ.
func avgBenchInput(b *testing.B, mp *mpool.MPool, typ types.Type, mode string) *vector.Vector {
	vec := vector.NewVec(typ, mp)
	for row := range avgBenchRows {
		if err := vector.AppendAny(vec, avgBenchValue(typ, row%1000), mode == "nullable" && row%17 == 0, mp); err != nil {
			b.Fatal(err)
		}
	}
	return vec
}

// avgBenchGroups returns count batches of group ids that together reach
// every group, as the groups of an operator all have rows.
func avgBenchGroups(shape avgBenchShape, count int) [][]uint64 {
	n := shape.groups
	batches := make([][]uint64, count)
	seed := uint64(1)
	for bi := range batches {
		batches[bi] = make([]uint64, avgBenchRows)
		for i := range batches[bi] {
			// A fixed pseudo-random sequence: a regular order would line up
			// with loops that take rows in turn.
			seed = seed*6364136223846793005 + 1442695040888963407
			id := int((seed >> 33) % uint64(n))
			switch shape.order {
			case "runs":
				id = (bi*avgBenchRows/32 + i/32) % n
			case "sorted":
				id = i * n / avgBenchRows
			}
			batches[bi][i] = uint64(id) + 1
		}
	}
	return batches
}

// avgBenchExecs makes the executors for run with room for groups groups.
func avgBenchExecs(b *testing.B, mp *mpool.MPool, run []AggFuncExecExpression, typ types.Type, groups int) []GroupAggFuncExec {
	execs := make([]GroupAggFuncExec, len(run))
	for i, agg := range run {
		var err error
		if groups == 1 {
			execs[i], err = MakeSingleGroupAgg(mp, agg.aggID, false, nil, nil, typ)
		} else {
			execs[i], err = MakeGroupAgg(mp, agg.aggID, false, nil, nil, typ)
		}
		if err == nil {
			err = execs[i].GroupGrow(groups)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	return execs
}

// avgBenchFill fills one batch into every executor, a fill of
// hashmap.UnitLimit rows at a time, preflighting each fill first.
func avgBenchFill(b *testing.B, execs []GroupAggFuncExec, groups []uint64, vectors []*vector.Vector) {
	for offset := 0; offset < len(groups); offset += hashmap.UnitLimit {
		part := groups[offset:min(offset+hashmap.UnitLimit, len(groups))]
		for _, exec := range execs {
			if err := exec.PreflightBatchFill(offset, part, vectors); err != nil {
				b.Fatal(err)
			}
		}
		for _, exec := range execs {
			if err := exec.BatchFill(offset, part, vectors); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// BenchmarkAvgFill measures the fills alone, per input row: one batch of
// avgBenchRows rows into executors that have every group already.
func BenchmarkAvgFill(b *testing.B) {
	avgBenchCases(b, func(b *testing.B, c avgBenchCase) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := avgBenchInput(b, mp, c.typ, c.mode)
		defer vec.Free(mp)
		count := max(1, c.shape.groups/avgBenchRows)
		if c.shape.groups == avgBenchRows {
			count = 32
		}
		batches := avgBenchGroups(c.shape, count)
		execs := avgBenchExecs(b, mp, c.plan.Run, c.typ, c.shape.groups)
		defer func() {
			for _, exec := range execs {
				exec.Free()
			}
		}()
		vectors := []*vector.Vector{vec}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			avgBenchFill(b, execs, batches[i%len(batches)], vectors)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/avgBenchRows, "ns/row")
	})
}

// BenchmarkAvgQuery measures a whole aggregation per input row: making the
// executors and their groups, filling every batch once, flushing, and
// turning the results into the query's columns (GroupAggregates.Outputs,
// which finishes a derived AVG), then freeing everything. A query has 8
// batches of avgBenchRows rows, 32 for 8192 groups, and for 1048576 groups
// 128, about one row a group, where the work per group weighs most.
func BenchmarkAvgQuery(b *testing.B) {
	avgBenchCases(b, func(b *testing.B, c avgBenchCase) {
		mp := mpool.MustNewZero()
		defer mpool.DeleteMPool(mp)
		vec := avgBenchInput(b, mp, c.typ, c.mode)
		defer vec.Free(mp)
		count := max(8, c.shape.groups/avgBenchRows)
		if c.shape.groups == avgBenchRows {
			count = 32
		}
		batches := avgBenchGroups(c.shape, count)
		vectors := []*vector.Vector{vec}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			execs := avgBenchExecs(b, mp, c.plan.Run, c.typ, c.shape.groups)
			for _, groups := range batches {
				avgBenchFill(b, execs, groups, vectors)
			}
			results := make([][]*vector.Vector, len(execs))
			for i, exec := range execs {
				var err error
				if results[i], err = exec.Flush(); err != nil {
					b.Fatal(err)
				}
				exec.Free()
			}
			outputs, err := c.plan.Outputs(mp, results)
			if err != nil {
				b.Fatal(err)
			}
			for _, vecs := range outputs {
				for _, out := range vecs {
					out.Free(mp)
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(count*avgBenchRows), "ns/row")
	})
}

// avgBenchValue is v as a value of typ.
func avgBenchValue(typ types.Type, v int) any {
	// typeswitch:partial the types the AVG benchmarks run
	switch typ.Oid {
	case types.T_int16:
		return int16(v)
	case types.T_int32:
		return int32(v)
	case types.T_int64:
		return int64(v)
	case types.T_float64:
		return float64(v) / 4
	case types.T_decimal128:
		return types.Decimal128{B0_63: uint64(v)}
	}
	return types.Decimal64(v)
}
