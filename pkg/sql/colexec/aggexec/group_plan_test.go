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
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// groupPlanColumn is an aggregate argument: column pos of the test input.
func groupPlanColumn(pos int, typ types.Type) []*plan.Expr {
	return []*plan.Expr{{
		Typ:  plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(pos)}},
	}}
}

// groupPlanNotNull declares an argument NOT NULL, as a plan does for a NOT
// NULL column. Only such counts share a count of rows.
func groupPlanNotNull(args []*plan.Expr) []*plan.Expr {
	for _, arg := range args {
		arg.Typ.NotNullable = true
	}
	return args
}

// groupPlanRepeatable treats an argument in a column from 8 up as one that is
// not repeatable, such as rand().
func groupPlanRepeatable(expr *plan.Expr) bool {
	return expr.GetCol().GetColPos() < 8
}

// requireArgumentSources checks what each aggregate of the run takes its
// arguments from: itself, or an earlier aggregate that evaluates the same
// arguments itself.
func requireArgumentSources(t *testing.T, run GroupAggregates) {
	t.Helper()
	for i := range run.Run {
		source := run.ArgumentSource(i)
		require.LessOrEqual(t, source, i)
		require.Equal(t, source, run.ArgumentSource(source))
		require.True(t, sameArguments(run.Run[source].argExpressions, run.Run[i].argExpressions))
	}
}

// groupPlanNames renders a list as "sum(0) count(0)" for comparison.
func groupPlanNames(aggs []AggFuncExecExpression) string {
	names := map[int64]string{
		AggIdOfSum: "sum", AggIdOfAvg: "avg", AggIdOfCountColumn: "count",
		AggIdOfCountStar: "starcount", AggIdOfMin: "min", AggIdOfMax: "max",
		AggIdOfCountNullRows: "nulls",
	}
	parts := make([]string, len(aggs))
	for i, agg := range aggs {
		parts[i] = fmt.Sprintf("%s(%d)", names[agg.aggID], agg.argExpressions[0].GetCol().ColPos)
		if agg.isDistinct {
			parts[i] = "distinct " + parts[i]
		}
	}
	return strings.Join(parts, " ")
}

// TestPlanGroupAggregates: what the operator runs for a list, and that the
// results of the run, turned into outputs, are what running the list itself
// returns, vector for vector. The columns are 0: DECIMAL(15,2) with NULLs,
// 1: DECIMAL(15,2), 2: INT with NULLs, 3: DOUBLE, 4: DECIMAL(18,2), and 5:
// DECIMAL(15,2) with NULLs though declared NOT NULL, as the outer side of a
// join can be. Columns 1, 3, 4 and 5 are declared NOT NULL.
func TestPlanGroupAggregates(t *testing.T) {
	columns := []avgFromSumArg{
		avgFromSumDecimalArg(types.T_decimal64, 15, 2),
		avgFromSumDecimalArg(types.T_decimal64, 15, 2),
		{typ: types.T_int32.ToType(), value: func(rng *rand.Rand) any { return int64(rng.Intn(2001) - 1000) }},
		{typ: types.T_float64.ToType(), value: func(rng *rand.Rand) any { return float64(rng.Intn(1<<20)) / 4 }},
		avgFromSumDecimalArg(types.T_decimal64, 18, 2),
		avgFromSumDecimalArg(types.T_decimal64, 15, 2),
	}
	agg := func(id int64, column int) AggFuncExecExpression {
		args := groupPlanColumn(column, columns[column].typ)
		if column != 0 && column != 2 {
			args = groupPlanNotNull(args)
		}
		return MakeAggFunctionExpression(id, false, args, nil)
	}
	distinct := MakeAggFunctionExpression(AggIdOfCountColumn, true, groupPlanColumn(1, columns[1].typ), nil)
	executeShort := map[string]bool{
		"sum, avg and count of one column":                      true,
		"avg before its sum":                                    true,
		"two columns and other aggregates":                      true,
		"avg alone of an int and a wide decimal":                true,
		"avg beside the wider sum":                              true,
		"counts of two columns":                                 true,
		"count star and a count":                                true,
		"counts of a column declared not null that holds nulls": true,
	}
	for _, tc := range []struct {
		name string
		aggs []AggFuncExecExpression
		run  string
	}{
		{"avg alone", []AggFuncExecExpression{agg(AggIdOfAvg, 0)}, "sum(0) count(0)"},
		{"sum, avg and count of one column", []AggFuncExecExpression{agg(AggIdOfSum, 0), agg(AggIdOfAvg, 0), agg(AggIdOfCountColumn, 0)}, "sum(0) count(0)"},
		{"avg before its sum", []AggFuncExecExpression{agg(AggIdOfCountColumn, 0), agg(AggIdOfAvg, 0), agg(AggIdOfSum, 0)}, "count(0) sum(0)"},
		{"the same avg twice", []AggFuncExecExpression{agg(AggIdOfAvg, 1), agg(AggIdOfAvg, 1)}, "sum(1) count(1)"},
		{"the same sum twice beside its avg", []AggFuncExecExpression{agg(AggIdOfSum, 1), agg(AggIdOfSum, 1), agg(AggIdOfAvg, 1)}, "sum(1) count(1)"},
		{"two columns and other aggregates", []AggFuncExecExpression{
			agg(AggIdOfMin, 0), agg(AggIdOfAvg, 0), agg(AggIdOfCountStar, 1), agg(AggIdOfAvg, 1), agg(AggIdOfSum, 1), agg(AggIdOfMax, 3), agg(AggIdOfAvg, 3),
		}, "min(0) sum(0) count(0) starcount(1) sum(1) nulls(1) max(3) sum(3) nulls(3)"},
		{"avg of a double beside its sum", []AggFuncExecExpression{agg(AggIdOfAvg, 3), agg(AggIdOfSum, 3)}, "sum(3) count(3)"},
		// SUM over INT runs on a count-free executor. SUM over DECIMAL(18,2)
		// runs on the executor AVG has, which fills the sum and the count
		// together faster than SUM and COUNT apart.
		{"avg alone of an int and a wide decimal", []AggFuncExecExpression{agg(AggIdOfAvg, 2), agg(AggIdOfAvg, 4)}, "sum(2) count(2) avg(4)"},
		{"avg beside the wider sum", []AggFuncExecExpression{agg(AggIdOfAvg, 2), agg(AggIdOfSum, 2), agg(AggIdOfSum, 4), agg(AggIdOfAvg, 4)}, "sum(2) count(2) sum(4) count(4)"},
		{"no avg", []AggFuncExecExpression{agg(AggIdOfSum, 0), agg(AggIdOfCountColumn, 0), agg(AggIdOfSum, 0)}, "sum(0) count(0) sum(0)"},
		{"a distinct aggregate", []AggFuncExecExpression{agg(AggIdOfAvg, 0), distinct}, "avg(0) distinct count(1)"},
		// Two or more counts share one count of rows; one count runs alone,
		// and so does a count of an argument that may be NULL.
		{"one count", []AggFuncExecExpression{agg(AggIdOfCountColumn, 1)}, "count(1)"},
		{"one count beside a sum", []AggFuncExecExpression{agg(AggIdOfSum, 3), agg(AggIdOfCountColumn, 3)}, "sum(3) count(3)"},
		{"counts of two columns", []AggFuncExecExpression{agg(AggIdOfCountColumn, 1), agg(AggIdOfCountColumn, 3)}, "nulls(1) nulls(3) starcount(1)"},
		{"counts of two nullable columns", []AggFuncExecExpression{agg(AggIdOfCountColumn, 0), agg(AggIdOfCountColumn, 2)}, "count(0) count(2)"},
		{"count star and a count", []AggFuncExecExpression{agg(AggIdOfCountStar, 1), agg(AggIdOfCountColumn, 3)}, "starcount(1) nulls(3)"},
		{"count star and a count of a nullable column", []AggFuncExecExpression{agg(AggIdOfCountStar, 1), agg(AggIdOfCountColumn, 0)}, "starcount(1) count(0)"},
		{"counts of a nullable and a not null column", []AggFuncExecExpression{
			agg(AggIdOfCountColumn, 0), agg(AggIdOfCountColumn, 1), agg(AggIdOfCountColumn, 3),
		}, "count(0) nulls(1) nulls(3) starcount(1)"},
		{"count star twice and a count twice", []AggFuncExecExpression{
			agg(AggIdOfCountStar, 1), agg(AggIdOfCountColumn, 3), agg(AggIdOfCountStar, 3), agg(AggIdOfCountColumn, 3),
		}, "starcount(1) nulls(3) starcount(3)"},
		{"counts of a column declared not null that holds nulls", []AggFuncExecExpression{
			agg(AggIdOfCountColumn, 5), agg(AggIdOfCountColumn, 1),
		}, "nulls(5) nulls(1) starcount(5)"},
		{"counts of columns without nulls and an avg", []AggFuncExecExpression{
			agg(AggIdOfCountColumn, 1), agg(AggIdOfAvg, 3), agg(AggIdOfCountColumn, 3), agg(AggIdOfMax, 1),
		}, "nulls(1) sum(3) nulls(3) max(1) starcount(1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := PlanGroupAggregates(tc.aggs, groupPlanRepeatable)
			require.Equal(t, strings.Join(strings.Fields(tc.run), " "), groupPlanNames(run.Run))
			require.Equal(t, groupPlanNames(run.Run) != groupPlanNames(tc.aggs), run.Derived())
			requireArgumentSources(t, run)
			// Every case checks planning; representative cases cover execution
			// equivalence without repeating the large input for every plan in short mode.
			if testing.Short() && !executeShort[tc.name] {
				return
			}

			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			rng := rand.New(rand.NewSource(int64(len(tc.name))))
			// Two state chunks; the last group gets no rows, and every row of
			// column 0 in group 3 is NULL. Keep one full-size, multi-aggregate
			// control; other plans still cross AggBatchSize.
			rows := 10000
			if tc.name == "two columns and other aggregates" {
				rows = 30000
			}
			const groups = AggBatchSize + 40
			ids := make([]uint64, rows)
			for i := range ids {
				if i%13 != 0 {
					ids[i] = uint64(rng.Intn(groups-1)) + 1
				}
			}
			inputs := make([]*vector.Vector, len(columns))
			for c, column := range columns {
				inputs[c] = vector.NewVec(column.typ, mp)
				for i := 0; i < rows; i++ {
					isNull := (c == 0 || c == 5) && (ids[i] == 3 || rng.Intn(5) == 0) || c == 2 && rng.Intn(7) == 0
					appendAvgFromSumValue(t, inputs[c], column.typ, column.value(rng), isNull, mp)
				}
			}
			results := func(aggs []AggFuncExecExpression) [][]*vector.Vector {
				flushed := make([][]*vector.Vector, len(aggs))
				for i, expr := range aggs {
					input := inputs[expr.argExpressions[0].GetCol().ColPos]
					exec, err := MakeGroupAgg(mp, expr.aggID, expr.isDistinct, nil, nil, *input.GetType())
					require.NoError(t, err)
					require.NoError(t, exec.GroupGrow(groups))
					for offset := 0; offset < rows; offset += 256 {
						require.NoError(t, exec.BatchFill(offset, ids[offset:min(offset+256, rows)], []*vector.Vector{input}))
					}
					flushed[i], err = exec.Flush()
					require.NoError(t, err)
					exec.Free()
				}
				return flushed
			}
			want := results(tc.aggs)
			got, err := run.Outputs(mp, results(run.Run))
			require.NoError(t, err)
			require.Len(t, got, len(want))
			for i := range want {
				require.Len(t, got[i], len(want[i]), "aggregate %d", i)
				for chunk := range want[i] {
					requireSameAvgVector(t, want[i][chunk], got[i][chunk])
					want[i][chunk].Free(mp)
					got[i][chunk].Free(mp)
				}
			}
			for _, input := range inputs {
				input.Free(mp)
			}
			// Nothing of the run is left behind: not the counts only an AVG read.
			require.Zero(t, mp.CurrNB())
		})
	}
}

// TestPlanGroupAggregatesArgumentsThatAreNotRepeatable: an argument that is
// not repeatable, such as rand(), is evaluated for each aggregate of the
// query that has it, as the query asks, and a SUM or COUNT of the query over
// it is not the one an AVG runs. The SUM and the COUNT of an AVG share the
// AVG's own evaluation. Columns 8 and 9 are not repeatable, 3 is. Every
// argument is declared NOT NULL, so counts share a count of rows.
func TestPlanGroupAggregatesArgumentsThatAreNotRepeatable(t *testing.T) {
	double := types.T_float64.ToType()
	wide := types.New(types.T_decimal64, 18, 2)
	agg := func(id int64, column int) AggFuncExecExpression {
		typ := double
		if column == 8 {
			typ = wide
		}
		return MakeAggFunctionExpression(id, false, groupPlanNotNull(groupPlanColumn(column, typ)), nil)
	}
	for _, tc := range []struct {
		name    string
		aggs    []AggFuncExecExpression
		run     string
		sources []int
	}{
		{"sum, max and avg", []AggFuncExecExpression{agg(AggIdOfSum, 9), agg(AggIdOfMax, 9), agg(AggIdOfAvg, 9)},
			"sum(9) max(9) sum(9) count(9)", []int{0, 1, 2, 2}},
		{"sum, max and avg of a repeatable argument", []AggFuncExecExpression{agg(AggIdOfSum, 3), agg(AggIdOfMax, 3), agg(AggIdOfAvg, 3)},
			"sum(3) max(3) count(3)", []int{0, 0, 0}},
		{"avg alone", []AggFuncExecExpression{agg(AggIdOfAvg, 9)}, "sum(9) count(9)", []int{0, 0}},
		{"avg twice", []AggFuncExecExpression{agg(AggIdOfAvg, 9), agg(AggIdOfAvg, 9)},
			"sum(9) nulls(9) sum(9) nulls(9) starcount(9)", []int{0, 0, 2, 2, 0}},
		{"count and sum beside the avg", []AggFuncExecExpression{agg(AggIdOfCountColumn, 9), agg(AggIdOfAvg, 9), agg(AggIdOfSum, 9)},
			"nulls(9) sum(9) nulls(9) sum(9) starcount(9)", []int{0, 1, 1, 3, 0}},
		{"sum and count beside the avg of a repeatable argument", []AggFuncExecExpression{agg(AggIdOfSum, 9), agg(AggIdOfCountColumn, 9), agg(AggIdOfAvg, 3)},
			"sum(9) nulls(9) sum(3) nulls(3) starcount(9)", []int{0, 1, 2, 2, 1}},
		// Two counts share a count of rows, which uses the evaluation of the
		// first; each counts the NULL rows of its own evaluation.
		// SUM over DECIMAL(18,2) runs on the executor AVG has, so its AVG is
		// derived only to share the query's SUM, which it cannot share here.
		{"avg beside the sum of a wide decimal", []AggFuncExecExpression{agg(AggIdOfSum, 8), agg(AggIdOfAvg, 8)},
			"sum(8) avg(8)", nil},
		{"avg of a wide decimal in a derived list", []AggFuncExecExpression{agg(AggIdOfSum, 8), agg(AggIdOfAvg, 8), agg(AggIdOfAvg, 3)},
			"sum(8) avg(8) sum(3) count(3)", []int{0, 1, 2, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := PlanGroupAggregates(tc.aggs, groupPlanRepeatable)
			require.Equal(t, tc.run, groupPlanNames(run.Run))
			require.Equal(t, tc.sources != nil, run.Derived())
			requireArgumentSources(t, run)
			for i := range run.Run {
				want := i
				if tc.sources != nil {
					want = tc.sources[i]
				}
				require.Equal(t, want, run.ArgumentSource(i), "aggregate %d of the run", i)
			}
		})
	}
}

// TestGroupOutputsFreesEverythingOnError: an AVG whose finish fails leaves no
// vector of the run or of the outputs built before it.
func TestGroupOutputsFreesEverythingOnError(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.New(types.T_decimal256, 40, 2)
	arg := groupPlanColumn(0, typ)
	aggs := []AggFuncExecExpression{
		MakeAggFunctionExpression(AggIdOfSum, false, arg, nil),
		MakeAggFunctionExpression(AggIdOfSum, false, arg, nil),
		MakeAggFunctionExpression(AggIdOfAvg, false, arg, nil),
	}
	run := PlanGroupAggregates(aggs, groupPlanRepeatable)
	require.Equal(t, "sum(0) count(0)", groupPlanNames(run.Run))
	// A sum that does not fit AVG's result type.
	sums := vector.NewVec(SumReturnType([]types.Type{typ}), mp)
	huge := types.Decimal256{B0_63: ^uint64(0), B64_127: ^uint64(0), B128_191: ^uint64(0), B192_255: ^uint64(0) >> 1}
	require.NoError(t, vector.AppendFixed(sums, huge, false, mp))
	counts := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(counts, int64(1), false, mp))
	_, err := run.Outputs(mp, [][]*vector.Vector{{sums}, {counts}})
	require.Error(t, err)
	require.Zero(t, mp.CurrNB())
}

// TestPlanGroupAggregatesAvgAlone: an AVG alone is finished from SUM and
// COUNT exactly where its SUM runs on a count-free executor, and then
// returns what the AVG executor returns, to the bit for FLOAT and DOUBLE.
func TestPlanGroupAggregatesAvgAlone(t *testing.T) {
	derived := 0
	for _, arg := range avgFromSumArgs() {
		t.Run(arg.typ.String(), func(t *testing.T) {
			aggs := []AggFuncExecExpression{MakeAggFunctionExpression(AggIdOfAvg, false, groupPlanColumn(0, arg.typ), nil)}
			run := PlanGroupAggregates(aggs, groupPlanRepeatable)
			sum := []types.Type{arg.typ}
			countFree := groupSum128(AggIdOfSum, false, sum) || groupSum64(AggIdOfSum, false, sum)
			require.Equal(t, countFree, run.Derived())
			if !run.Derived() {
				return
			}
			derived++
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			rng := rand.New(rand.NewSource(int64(arg.typ.Oid)))
			const rows, groups = 20000, AggBatchSize + 40
			ids := make([]uint64, rows)
			input := vector.NewVec(arg.typ, mp)
			for i := range ids {
				if i%13 != 0 {
					ids[i] = uint64(rng.Intn(groups-1)) + 1
				}
				appendAvgFromSumValue(t, input, arg.typ, arg.value(rng), rng.Intn(7) == 0, mp)
			}
			results := func(aggs []AggFuncExecExpression) [][]*vector.Vector {
				flushed := make([][]*vector.Vector, len(aggs))
				for i, expr := range aggs {
					exec, err := MakeGroupAgg(mp, expr.aggID, false, nil, nil, arg.typ)
					require.NoError(t, err)
					require.NoError(t, exec.GroupGrow(groups))
					// Fills of hashmap.UnitLimit rows, as the group operator
					// makes them.
					for offset := 0; offset < rows; offset += hashmap.UnitLimit {
						require.NoError(t, exec.BatchFill(offset, ids[offset:min(offset+hashmap.UnitLimit, rows)], []*vector.Vector{input}))
					}
					flushed[i], err = exec.Flush()
					require.NoError(t, err)
					exec.Free()
				}
				return flushed
			}
			want := results(aggs)
			got, err := run.Outputs(mp, results(run.Run))
			require.NoError(t, err)
			for chunk := range want[0] {
				requireSameAvgVector(t, want[0][chunk], got[0][chunk])
				want[0][chunk].Free(mp)
				got[0][chunk].Free(mp)
			}
			input.Free(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
	// Every integer and float, and DECIMAL64 of up to 16 digits.
	require.Greater(t, derived, 10)
}

// TestPlanGroupAggregatesWideDecimalAvg: AVG over a DECIMAL256 wider than
// avgFromSumMaxDecimal256Width keeps its own executor even beside its SUM,
// since SUM over the same values can fail its result check where their
// average fits: two values of 9e64 sum to 66 digits, beyond SUM's
// DECIMAL(65).
func TestPlanGroupAggregatesWideDecimalAvg(t *testing.T) {
	for width, derived := range map[int32]bool{avgFromSumMaxDecimal256Width: true, avgFromSumMaxDecimal256Width + 1: false, 65: false} {
		typ := types.New(types.T_decimal256, width, 0)
		aggs := []AggFuncExecExpression{
			MakeAggFunctionExpression(AggIdOfSum, false, groupPlanColumn(0, typ), nil),
			MakeAggFunctionExpression(AggIdOfAvg, false, groupPlanColumn(0, typ), nil),
		}
		require.Equal(t, derived, PlanGroupAggregates(aggs, groupPlanRepeatable).Derived(), "width %d", width)
	}

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.New(types.T_decimal256, 65, 0)
	value, err := types.ParseDecimal256("9"+strings.Repeat("0", 64), 65, 0)
	require.NoError(t, err)
	input := vector.NewVec(typ, mp)
	defer input.Free(mp)
	for range 2 {
		require.NoError(t, vector.AppendFixed(input, value, false, mp))
	}
	flush := func(id int64) ([]*vector.Vector, error) {
		exec, err := MakeGroupAgg(mp, id, false, nil, nil, typ)
		require.NoError(t, err)
		defer exec.Free()
		require.NoError(t, exec.GroupGrow(1))
		require.NoError(t, exec.BatchFill(0, []uint64{1, 1}, []*vector.Vector{input}))
		return exec.Flush()
	}
	_, err = flush(AggIdOfSum)
	require.ErrorContains(t, err, "beyond the range")
	avg, err := flush(AggIdOfAvg)
	require.NoError(t, err)
	got := vector.MustFixedColNoTypeCheck[types.Decimal256](avg[0])[0]
	require.Equal(t, "9"+strings.Repeat("0", 64), strings.Split(got.Format(avg[0].GetType().Scale), ".")[0])
	for _, v := range avg {
		v.Free(mp)
	}
}

// TestRunPartialsOfSharedCounts: a merge adds to each aggregate of the query
// the value of blocks summed from their metadata. With counts shared, the
// values the plan gives the count of rows and the NULL counts must make each
// COUNT the rows it scanned plus its value, with and without a COUNT(*) in
// the query. One group; column 0 has NULLs, column 1 none. Both are
// declared NOT NULL, so their counts are shared; column 0 holds NULLs anyway,
// as the outer side of a join can.
func TestRunPartialsOfSharedCounts(t *testing.T) {
	typ := types.New(types.T_decimal64, 15, 2)
	agg := func(id int64, column int) AggFuncExecExpression {
		return MakeAggFunctionExpression(id, false, groupPlanNotNull(groupPlanColumn(column, typ)), nil)
	}
	for _, tc := range []struct {
		name     string
		aggs     []AggFuncExecExpression
		partials []any
	}{
		{"count star and counts", []AggFuncExecExpression{agg(AggIdOfCountStar, 1), agg(AggIdOfCountColumn, 0), agg(AggIdOfMin, 1), agg(AggIdOfCountColumn, 1)},
			[]any{int64(1000), int64(600), nil, int64(1000)}},
		{"counts only", []AggFuncExecExpression{agg(AggIdOfCountColumn, 0), agg(AggIdOfCountColumn, 1)},
			[]any{int64(600), int64(1000)}},
		{"counts of one column", []AggFuncExecExpression{agg(AggIdOfCountColumn, 0), agg(AggIdOfCountStar, 0), agg(AggIdOfCountColumn, 0)},
			[]any{int64(0), int64(1000), int64(0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := PlanGroupAggregates(tc.aggs, groupPlanRepeatable)
			require.True(t, plan.Derived())
			values, err := plan.RunPartials(tc.partials)
			require.NoError(t, err)
			require.Len(t, values, len(plan.Run))

			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			const rows = 1000
			inputs := make([]*vector.Vector, 2)
			for c := range inputs {
				inputs[c] = vector.NewVec(typ, mp)
				for i := 0; i < rows; i++ {
					require.NoError(t, vector.AppendFixed(inputs[c], types.Decimal64(i), c == 0 && i%3 == 0, mp))
				}
			}
			groups := make([]uint64, rows)
			for i := range groups {
				groups[i] = 1
			}
			results := make([][]*vector.Vector, len(plan.Run))
			for i, expr := range plan.Run {
				exec, err := MakeGroupAgg(mp, expr.aggID, false, nil, nil, typ)
				require.NoError(t, err)
				require.NoError(t, exec.GroupGrow(1))
				require.NoError(t, exec.BatchFill(0, groups, []*vector.Vector{inputs[expr.argExpressions[0].GetCol().ColPos]}))
				if values[i] != nil {
					require.NoError(t, exec.SeedStatistics(values[i]))
				}
				results[i], err = exec.Flush()
				require.NoError(t, err)
				exec.Free()
			}
			outputs, err := plan.Outputs(mp, results)
			require.NoError(t, err)
			for i, expr := range tc.aggs {
				if expr.aggID == AggIdOfCountStar || expr.aggID == AggIdOfCountColumn {
					want := tc.partials[i].(int64) + rows
					if expr.aggID == AggIdOfCountColumn && expr.argExpressions[0].GetCol().ColPos == 0 {
						want -= rows/3 + 1
					}
					require.Equal(t, []int64{want}, vector.MustFixedColNoTypeCheck[int64](outputs[i][0]), "aggregate %d", i)
				}
				for _, vec := range outputs[i] {
					vec.Free(mp)
				}
			}
			for _, input := range inputs {
				input.Free(mp)
			}
			require.Zero(t, mp.CurrNB())
		})
	}
}

// TestRunPartialsRejectsWhatItCannotMap: an AVG finished from a SUM has no
// partial result, and a shared COUNT without one would be counted wrong.
func TestRunPartialsRejectsWhatItCannotMap(t *testing.T) {
	typ := types.New(types.T_decimal64, 15, 2)
	// Declared NOT NULL, so the counts below are shared.
	agg := func(id int64, column int) AggFuncExecExpression {
		return MakeAggFunctionExpression(id, false, groupPlanNotNull(groupPlanColumn(column, typ)), nil)
	}
	plan := PlanGroupAggregates([]AggFuncExecExpression{agg(AggIdOfAvg, 0)}, groupPlanRepeatable)
	_, err := plan.RunPartials([]any{int64(1)})
	require.Error(t, err)
	plan = PlanGroupAggregates([]AggFuncExecExpression{agg(AggIdOfCountStar, 1), agg(AggIdOfCountColumn, 0), agg(AggIdOfCountColumn, 1)}, groupPlanRepeatable)
	_, err = plan.RunPartials([]any{int64(10), int64(5), nil})
	require.Error(t, err)
	values, err := plan.RunPartials(nil)
	require.NoError(t, err)
	for _, v := range values {
		require.Nil(t, v)
	}
}

// TestPlanGroupAggregatesAsItIsAllocatesNothing: a list with nothing to
// derive and no counts to share runs as it is, and planning it allocates
// nothing, as before counts were shared.
func TestPlanGroupAggregatesAsItIsAllocatesNothing(t *testing.T) {
	typ := types.New(types.T_decimal64, 15, 2)
	nullable := func(id int64, column int) AggFuncExecExpression {
		return MakeAggFunctionExpression(id, false, groupPlanColumn(column, typ), nil)
	}
	notNull := func(id int64, column int) AggFuncExecExpression {
		return MakeAggFunctionExpression(id, false, groupPlanNotNull(groupPlanColumn(column, typ)), nil)
	}
	for _, tc := range []struct {
		name string
		aggs []AggFuncExecExpression
	}{
		{"one count", []AggFuncExecExpression{notNull(AggIdOfCountColumn, 0)}},
		{"count star", []AggFuncExecExpression{notNull(AggIdOfCountStar, 0)}},
		{"counts that may be null beside count star", []AggFuncExecExpression{
			nullable(AggIdOfCountStar, 0), nullable(AggIdOfCountColumn, 1), nullable(AggIdOfCountColumn, 2),
		}},
		{"sum and min", []AggFuncExecExpression{notNull(AggIdOfSum, 0), notNull(AggIdOfMin, 1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, PlanGroupAggregates(tc.aggs, groupPlanRepeatable).Derived())
			require.Zero(t, testing.AllocsPerRun(100, func() {
				_ = PlanGroupAggregates(tc.aggs, groupPlanRepeatable)
			}))
		})
	}
}
