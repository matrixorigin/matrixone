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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// GroupAggregates is what a group operator runs for the aggregates of a
// query. AVG(x) is SUM(x) divided by the number of non-NULL x, so the operator
// runs those two, each once however many of SUM(x), COUNT(x) and AVG(x) the
// query has, and finishes AVG from their results when it outputs its groups.
//
// COUNT(x) is the rows of a group less those where x is NULL. Where it runs
// two or more counts, COUNT(*) or COUNT over different arguments declared NOT
// NULL, the operator counts the rows once, and for each such COUNT(x) only
// the rows where x is NULL (AggIdOfCountNullRows), which costs nothing for a
// batch of x with no NULLs.
//
// Every operator of a query derives its GroupAggregates from the same list,
// so a partial state means the same on both sides of a merge, a spill or a
// remote pipeline.
type GroupAggregates struct {
	// Run is the aggregates the operator accumulates, merges and spills.
	Run []AggFuncExecExpression
	// outputs has, for each aggregate of the query, where its result comes
	// from. It is nil when Run is the query's list itself.
	outputs []groupOutput
	// argSource has, for each aggregate of Run, the aggregate of Run whose
	// evaluation of the arguments it uses: itself, or an earlier one. It is
	// nil when Run is the query's list itself.
	argSource []int
	// rows is the COUNT(*) of Run that counts the rows of each group for the
	// counts of nullRows, the aggregates of Run that count NULL rows; their
	// results become COUNT(x) in Outputs. nullRows is empty when no counts
	// are shared.
	rows     int
	nullRows []int
}

type groupOutput struct {
	// run is the aggregate of Run whose result this is, or for an AVG the
	// SUM over its argument.
	run int
	// count is, for an AVG, the COUNT over its argument (the count of NULL
	// rows where counts are shared), and -1 otherwise.
	count int
	// arg is an AVG's argument type.
	arg types.Type
}

// PlanGroupAggregates returns what to run for aggs, the aggregates of a
// query in their output order. repeatable reports whether two evaluations of
// an argument give the same values and diagnostics; both kinds of operator
// of a query must pass the same function, so that they run the same list.
//
// An AVG keeps SUM's state and a count, so it is finished from a SUM and a
// COUNT, shared with a SUM or COUNT the query has over the same argument.
// Counts are shared where there are two or more of them (shareCounts).
// A list with a DISTINCT aggregate runs as it is.
//
// Aggregates over the same repeatable arguments share one evaluation of
// them, and a SUM or COUNT over them runs once. An argument that is not
// repeatable, such as rand(), is evaluated for each aggregate of the query
// that has it, as the query asks: the SUM and the COUNT an AVG is finished
// from share the AVG's own evaluation and nothing else.
func PlanGroupAggregates(aggs []AggFuncExecExpression, repeatable func(*plan.Expr) bool) GroupAggregates {
	asIs := GroupAggregates{Run: aggs}
	shared := make([]bool, len(aggs))
	derives, counts, countStar := false, 0, false
	for i := range aggs {
		agg := &aggs[i]
		if agg.isDistinct {
			return asIs
		}
		shared[i] = repeatableArguments(agg.argExpressions, repeatable)
		derives = derives || avgFromSumOf(aggs, i, shared[i])
		switch {
		case sharesCount(agg):
			counts++
		case agg.aggID == AggIdOfCountStar && agg.extraConfig == nil:
			countStar = true
		}
	}
	// Without a derived AVG, the run has no count the list lacks, so counts
	// that cannot share in the list cannot share in the run either.
	if !derives && counts < 2 && (counts == 0 || !countStar) {
		return asIs
	}
	derived := GroupAggregates{
		Run:       make([]AggFuncExecExpression, 0, len(aggs)+1),
		outputs:   make([]groupOutput, len(aggs)),
		argSource: make([]int, 0, len(aggs)+1),
	}
	for i := range aggs {
		agg := &aggs[i]
		args := agg.argExpressions
		switch {
		case avgFromSumOf(aggs, i, shared[i]):
			sum := derived.sumOrCount(AggIdOfSum, args, shared[i], -1)
			derived.outputs[i] = groupOutput{
				run:   sum,
				count: derived.sumOrCount(AggIdOfCountColumn, args, shared[i], sum),
				arg:   types.MustTypeFromPlan(args[0].Typ),
			}
		case agg.extraConfig == nil && (agg.aggID == AggIdOfSum || agg.aggID == AggIdOfCountColumn):
			derived.outputs[i] = groupOutput{run: derived.sumOrCount(agg.aggID, args, shared[i], -1), count: -1}
		default:
			source := -1
			if shared[i] {
				source = derived.evaluationOf(args)
			}
			derived.outputs[i] = groupOutput{run: derived.add(*agg, source), count: -1}
		}
	}
	if !derived.shareCounts() && !derives {
		return asIs
	}
	return derived
}

// shareCounts makes the counts of p.Run share one count of rows, where it
// has two or more: a COUNT(*) and a COUNT(x), or COUNTs over different
// arguments. Then the operator counts every row once and, for each COUNT(x),
// only the rows where x is NULL, instead of every row once per count. It
// reports whether it did. The count of rows does not depend on the values
// of an argument, so it can use any evaluation, repeatable or not.
//
// Only a COUNT(x) whose argument is declared NOT NULL takes part. Counting
// the NULL rows costs a step per NULL row, where COUNT(x) costs a step per
// non-NULL row, so a mostly NULL argument would make the shared count
// slower. A NULL counter still counts every NULL it is given, so a
// declaration that does not hold, as on the outer side of a join, costs time
// but not correctness.
func (p *GroupAggregates) shareCounts() bool {
	if !countsShare(p.Run) {
		return false
	}
	rows := countStarOf(p.Run)
	for i := range p.Run {
		if agg := &p.Run[i]; sharesCount(agg) {
			if rows < 0 {
				// COUNT(*) over the first COUNT's argument, which uses that
				// COUNT's evaluation of it.
				rows = p.add(MakeAggFunctionExpression(AggIdOfCountStar, false, agg.argExpressions, nil), p.argSource[i])
				agg = &p.Run[i]
			}
			p.Run[i] = MakeAggFunctionExpression(AggIdOfCountNullRows, false, agg.argExpressions, nil)
			p.nullRows = append(p.nullRows, i)
		}
	}
	p.rows = rows
	return true
}

// countsShare reports whether aggs has counts to share: two or more COUNT(x)
// that shareCounts takes, or one beside a COUNT(*).
func countsShare(aggs []AggFuncExecExpression) bool {
	counts := 0
	for i := range aggs {
		if sharesCount(&aggs[i]) {
			counts++
		}
	}
	return counts > 1 || counts == 1 && countStarOf(aggs) >= 0
}

// countStarOf returns the first plain COUNT(*) of aggs, or -1.
func countStarOf(aggs []AggFuncExecExpression) int {
	for i := range aggs {
		if agg := &aggs[i]; agg.aggID == AggIdOfCountStar && agg.extraConfig == nil && !agg.isDistinct {
			return i
		}
	}
	return -1
}

// sharesCount reports whether agg is a COUNT(x) that shareCounts turns into a
// count of the rows where x is NULL: one argument, declared NOT NULL.
func sharesCount(agg *AggFuncExecExpression) bool {
	return agg.aggID == AggIdOfCountColumn && agg.extraConfig == nil && !agg.isDistinct &&
		len(agg.argExpressions) == 1 && agg.argExpressions[0] != nil && agg.argExpressions[0].Typ.NotNullable
}

// sumOrCount returns the aggregate of Run that is the SUM or COUNT aggID over
// args. Over shared arguments that is one aggregate, which uses the first
// evaluation of them. Otherwise it is a new one, whose arguments come from
// source, an earlier aggregate of Run, or from an evaluation of its own when
// source is -1.
func (p *GroupAggregates) sumOrCount(aggID int64, args []*plan.Expr, shared bool, source int) int {
	if shared {
		for i := range p.Run {
			if p.Run[i].aggID == aggID && p.Run[i].extraConfig == nil && sameArguments(p.Run[i].argExpressions, args) {
				return i
			}
		}
		source = p.evaluationOf(args)
	}
	return p.add(MakeAggFunctionExpression(aggID, false, args, nil), source)
}

// evaluationOf returns the first aggregate of Run that evaluates args, or -1.
// The caller has established that args are repeatable.
func (p *GroupAggregates) evaluationOf(args []*plan.Expr) int {
	for i := range p.Run {
		if p.argSource[i] == i && sameArguments(p.Run[i].argExpressions, args) {
			return i
		}
	}
	return -1
}

// add appends agg to Run with its arguments from source, or from an
// evaluation of its own when source is -1, and returns its index.
func (p *GroupAggregates) add(agg AggFuncExecExpression, source int) int {
	i := len(p.Run)
	if source < 0 {
		source = i
	}
	p.Run = append(p.Run, agg)
	p.argSource = append(p.argSource, source)
	return i
}

// repeatableArguments reports whether every argument is repeatable.
func repeatableArguments(args []*plan.Expr, repeatable func(*plan.Expr) bool) bool {
	for _, arg := range args {
		if !repeatable(arg) {
			return false
		}
	}
	return true
}

// avgFromSumOf reports whether aggs[i] is an AVG that is finished from a
// SUM and a COUNT, which give what the AVG executor gives since AVG keeps
// SUM's state and a count. It is when that is faster (BenchmarkAvgQuery):
//   - SUM over the argument has a count-free executor (groupSum64,
//     groupSum128), which fills faster than the AVG executor;
//   - or the list has that SUM already, and shared, whether the argument is
//     repeatable, says the AVG can read it. The SUM is then filled once.
//
// Otherwise the AVG executor, which fills the sum and the count together,
// is faster than SUM and COUNT apart. Never for a DECIMAL256 argument wider
// than avgFromSumMaxDecimal256Width: SUM checks its result against
// min(width+22, 65) digits, which a sum of such values can exceed although
// their average fits.
func avgFromSumOf(aggs []AggFuncExecExpression, i int, shared bool) bool {
	agg := &aggs[i]
	if agg.aggID != AggIdOfAvg || agg.isDistinct || agg.extraConfig != nil || len(agg.argExpressions) != 1 {
		return false
	}
	arg := types.MustTypeFromPlan(agg.argExpressions[0].Typ)
	if arg.Oid == types.T_decimal256 && arg.Width > avgFromSumMaxDecimal256Width {
		return false
	}
	if sum := []types.Type{arg}; groupSum128(AggIdOfSum, false, sum) || groupSum64(AggIdOfSum, false, sum) {
		return true
	}
	for j := range aggs {
		if shared && aggs[j].aggID == AggIdOfSum && !aggs[j].isDistinct && aggs[j].extraConfig == nil &&
			sameArguments(aggs[j].argExpressions, agg.argExpressions) {
			return true
		}
	}
	return false
}

// avgFromSumMaxDecimal256Width is the widest DECIMAL256 argument whose SUM
// cannot fail SUM's result check where AVG succeeds: 2^63 rows of
// width-digit values need at most width+19 digits.
const avgFromSumMaxDecimal256Width = 65 - 19

// sameArguments reports whether two argument lists are the same expressions.
func sameArguments(a, b []*plan.Expr) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] && a[i].String() != b[i].String() {
			return false
		}
	}
	return true
}

// Derived reports whether Run differs from the query's aggregates.
func (p GroupAggregates) Derived() bool {
	return p.outputs != nil
}

// RunPartials turns partials, a value for each aggregate of the query that
// a merge adds to its result (the rows of blocks summed from their metadata,
// nil for none), into the values to add to the aggregates of Run.
//
// Where counts are shared, the rows count gets the value r of the query's
// COUNT(*), or of the first shared COUNT(x) when the query has none, and the
// NULL count of a COUNT(x) with value v gets r - v: the rows less the NULL
// rows are then v more. Every shared COUNT(x) needs a value then: blocks
// summed from their metadata are so for every aggregate of the query.
func (p GroupAggregates) RunPartials(partials []any) ([]any, error) {
	if p.outputs == nil {
		return partials, nil
	}
	values := make([]any, len(p.Run))
	shared := make(map[int]bool, len(p.nullRows))
	for _, i := range p.nullRows {
		shared[i] = true
	}
	for i, partial := range partials {
		if partial == nil || i >= len(p.outputs) {
			continue
		}
		if p.outputs[i].count >= 0 {
			return nil, moerr.NewInternalErrorNoCtxf("partial result for aggregate %d, an AVG finished from a SUM", i)
		}
		if run := p.outputs[i].run; !shared[run] {
			values[run] = partial
		}
	}
	if len(p.nullRows) == 0 {
		return values, nil
	}
	countOf := make(map[int]int64, len(p.nullRows))
	for i, partial := range partials {
		if partial == nil || i >= len(p.outputs) || !shared[p.outputs[i].run] {
			continue
		}
		v, ok := partial.(int64)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf("partial result %T for COUNT %d", partial, i)
		}
		countOf[p.outputs[i].run] = v
	}
	if len(countOf) == 0 && values[p.rows] == nil {
		return values, nil
	}
	if values[p.rows] == nil {
		values[p.rows] = countOf[p.nullRows[0]]
	}
	rows, ok := values[p.rows].(int64)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtxf("partial result %T for COUNT(*)", values[p.rows])
	}
	for _, run := range p.nullRows {
		v, ok := countOf[run]
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf("no partial result for the COUNT that aggregate %d of the run shares", run)
		}
		values[run] = rows - v
	}
	return values, nil
}

// ArgumentSource returns the aggregate of Run whose evaluation of the
// arguments aggregate i of Run uses: i itself, or an earlier aggregate.
func (p GroupAggregates) ArgumentSource(i int) int {
	if p.argSource == nil {
		return i
	}
	return p.argSource[i]
}

// Outputs turns the final results of Run, one list of vectors for each of its
// aggregates as Flush returns them, into the results of the query's
// aggregates. It takes the vectors over: the caller owns what it returns, and
// nothing after an error. A new vector comes from the pool of the vectors it
// is computed from, or from mp when they have none.
func (p GroupAggregates) Outputs(mp *mpool.MPool, results [][]*vector.Vector) (_ [][]*vector.Vector, err error) {
	if p.outputs == nil {
		return results, nil
	}
	pool := func(vec *vector.Vector) *mpool.MPool {
		if own := vec.MPool(); own != nil {
			return own
		}
		return mp
	}
	// A shared count holds the NULL rows of its group; the rows less those
	// are the COUNT.
	for _, run := range p.nullRows {
		for chunk, vec := range results[run] {
			counts := vector.MustFixedColNoTypeCheck[int64](vec)
			rows := vector.MustFixedColNoTypeCheck[int64](results[p.rows][chunk])
			for j := range counts {
				counts[j] = rows[j] - counts[j]
			}
		}
	}
	outputs := make([][]*vector.Vector, len(p.outputs))
	defer func() {
		if err != nil {
			for _, vecs := range outputs {
				freeGroupResults(vecs, pool)
			}
		}
		// What no output took: after an error everything, otherwise the
		// counts that only AVGs read.
		for _, vecs := range results {
			freeGroupResults(vecs, pool)
		}
	}()
	// uses counts the outputs that still need each result of Run for their
	// own values; the last of them takes the vectors themselves.
	uses := make([]int, len(results))
	for _, output := range p.outputs {
		uses[output.run]++
	}
	// The AVGs go first: they read the counts, which a COUNT of the query
	// takes afterwards.
	for _, avgs := range []bool{true, false} {
		for i, output := range p.outputs {
			if avgs != (output.count >= 0) {
				continue
			}
			source := results[output.run]
			uses[output.run]--
			last := uses[output.run] == 0
			outputs[i] = make([]*vector.Vector, len(source))
			for chunk, vec := range source {
				switch {
				case avgs:
					counts := vector.MustFixedColNoTypeCheck[int64](results[output.count][chunk])
					outputs[i][chunk], err = AvgFromSum(pool(vec), output.arg, vec, counts, last)
				case last:
					outputs[i][chunk] = vec
				default:
					outputs[i][chunk], err = vec.Dup(pool(vec))
				}
				if err != nil {
					return nil, err
				}
				if last {
					source[chunk] = nil
				}
			}
		}
	}
	return outputs, nil
}

func freeGroupResults(vecs []*vector.Vector, pool func(*vector.Vector) *mpool.MPool) {
	for i, vec := range vecs {
		if vec != nil {
			vec.Free(pool(vec))
			vecs[i] = nil
		}
	}
}
