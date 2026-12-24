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

package testutil

import (
	"math/rand"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// What a filter of a FilterChain does with a row.
const (
	filterTrue = iota
	filterFalse
	filterNull
	filterRowError   // fails on the row's value
	filterOtherError // fails with an error that is not about a value
)

// FilterChain is a random chain of filters for tests of the operators that
// evaluate one. Column 0 of its batches is the row's id, and column i+1 holds
// what filter i does with the row. So the outcome of evaluating the filters one
// after the other is known without any operator (Plain).
type FilterChain struct {
	Filters int
	// Calls and Errs are the evaluations since the last NewBatch: the filters,
	// and the errors they returned.
	Calls []int
	Errs  []error
}

// NewBatch returns random rows and forgets the evaluations so far.
func (c *FilterChain) NewBatch(rnd *rand.Rand) [][]int64 {
	c.Calls, c.Errs = nil, nil
	// A filter never fails, or fails rarely, or often; most are of one kind.
	fails := make([]int, c.Filters)
	for i := range fails {
		fails[i] = []int{0, 0, 10, 50}[rnd.Intn(4)]
	}
	rows := make([][]int64, 1+rnd.Intn(8))
	for id := range rows {
		rows[id] = []int64{int64(id)}
		for _, percent := range fails {
			does := int64(filterTrue)
			if rnd.Intn(100) < percent {
				does = filterRowError
				if rnd.Intn(10) == 0 {
					does = filterOtherError
				}
			} else if rnd.Intn(3) == 0 {
				does = filterFalse + int64(rnd.Intn(2))
			}
			rows[id] = append(rows[id], does)
		}
	}
	return rows
}

// Batch returns rows as a batch of BIGINT columns.
func (c *FilterChain) Batch(rows [][]int64, mp *mpool.MPool) (*batch.Batch, error) {
	bat := batch.NewWithSize(c.Filters + 1)
	for i := range bat.Vecs {
		bat.Vecs[i] = vector.NewVec(types.T_int64.ToType(), mp)
		for _, row := range rows {
			if err := vector.AppendFixed(bat.Vecs[i], row[i], false, mp); err != nil {
				return nil, err
			}
		}
	}
	bat.SetRowCount(len(rows))
	return bat, nil
}

// Exprs returns the filters' expressions: a column each, which has no effect and
// may be evaluated again.
func (c *FilterChain) Exprs() []*plan.Expr {
	exprs := make([]*plan.Expr, c.Filters)
	for i := range exprs {
		exprs[i] = &plan.Expr{Typ: types.T_int64.ToType().PlanType(),
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: int32(i + 1)}}}
	}
	return exprs
}

// Executor returns the executor of filter i. Its result lives until Free.
func (c *FilterChain) Executor(i int) *FilterChainExecutor {
	return &FilterChainExecutor{chain: c, filter: i}
}

// Plain evaluates the filters in their order, each once on the rows the ones
// before it left: the evaluations, and the ids kept or the first error.
func (c *FilterChain) Plain(rows [][]int64) (calls []int, kept []int64, err error) {
	for i := range c.Filters {
		if len(rows) == 0 {
			break
		}
		calls = append(calls, i)
		var left [][]int64
		for _, row := range rows {
			if err := filterChainError(i, row[0], row[i+1]); err != nil {
				return calls, nil, err
			}
			if row[i+1] == filterTrue {
				left = append(left, row)
			}
		}
		rows = left
	}
	for _, row := range rows {
		kept = append(kept, row[0])
	}
	return calls, kept, nil
}

// Check compares the outcome of an operator for rows with the plain one: kept
// are the ids it kept, unless it failed with err. earlier tells that a batch
// before this one failed in the plain order, which ends there.
func (c *FilterChain) Check(rows [][]int64, kept []int64, err error, earlier bool) (plainFailed bool, wrong error) {
	calls, _, plainErr := c.Plain(rows)
	plainFailed = plainErr != nil
	switch {
	case err != nil && (len(c.Errs) == 0 || err != c.Errs[0]):
		wrong = moerr.NewInternalErrorNoCtxf("error %v is not the first of the batch, %v", err, c.Errs)
	case plainErr == nil && err != nil && !(earlier && slices.ContainsFunc(c.Errs, isOtherError)):
		// After a repair the order has changed: a filter that fails for another
		// reason than a value may now see a row that the plain order drops first.
		wrong = moerr.NewInternalErrorNoCtxf("fails with %v, in the plain order it does not", err)
	case earlier:
	case plainErr == nil && !slices.Equal(calls, c.Calls):
		wrong = moerr.NewInternalErrorNoCtxf("evaluates the filters %v, in the plain order %v", c.Calls, calls)
	case err != nil && err.Error() != plainErr.Error():
		wrong = moerr.NewInternalErrorNoCtxf("fails with %v, in the plain order with %v", err, plainErr)
	}
	if err == nil {
		// A row is kept if it passes every filter, also in a batch that fails in
		// the plain order.
		var pass []int64
		for _, row := range rows {
			if !slices.ContainsFunc(row[1:], func(does int64) bool { return does != filterTrue }) {
				pass = append(pass, row[0])
			}
		}
		if !slices.Equal(pass, kept) {
			wrong = moerr.NewInternalErrorNoCtxf("keeps the rows %v, not %v", kept, pass)
		}
	} else if c.repairable(rows) {
		wrong = moerr.NewInternalErrorNoCtxf("fails with %v, although another filter drops each row that fails", err)
	}
	if wrong != nil {
		wrong = moerr.NewInternalErrorNoCtxf("%v; rows %v, evaluations %v", wrong, rows, c.Calls)
	}
	return plainFailed, wrong
}

// repairable reports whether only one filter fails, on rows' values, and
// another one drops each of these rows.
func (c *FilterChain) repairable(rows [][]int64) bool {
	failing := -1
	for _, row := range rows {
		dropped := slices.Contains(row[1:], filterFalse) || slices.Contains(row[1:], filterNull)
		for i, does := range row[1:] {
			if does == filterOtherError || does == filterRowError && (!dropped || failing >= 0 && failing != i) {
				return false
			}
			if does == filterRowError {
				failing = i
			}
		}
	}
	return true
}

func filterChainError(filter int, id, does int64) error {
	switch does {
	case filterRowError:
		return moerr.NewOutOfRangeNoCtxf("int", "filter %d, row %d", filter, id)
	case filterOtherError:
		return moerr.NewInternalErrorNoCtxf("filter %d, row %d", filter, id)
	}
	return nil
}

func isOtherError(err error) bool { return moerr.IsMoErrCode(err, moerr.ErrInternal) }

// FilterChainExecutor evaluates one filter of a FilterChain.
type FilterChainExecutor struct {
	chain  *FilterChain
	filter int
	result *vector.Vector
	mp     *mpool.MPool
}

func (e *FilterChainExecutor) Eval(proc *process.Process, bats []*batch.Batch, mask *bitmap.Bitmap) (*vector.Vector, error) {
	e.Free()
	e.chain.Calls = append(e.chain.Calls, e.filter)
	bat := bats[0]
	e.mp = proc.Mp()
	ids := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
	does := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[e.filter+1])
	values, nulls, same := make([]bool, len(ids)), make([]bool, len(ids)), true
	for row, id := range ids {
		if mask != nil && !mask.Contains(uint64(row)) {
			values[row] = true // not a row of the batch: must not be kept
			same = false
			continue
		}
		if err := filterChainError(e.filter, id, does[row]); err != nil {
			e.chain.Errs = append(e.chain.Errs, err)
			return nil, err
		}
		values[row], nulls[row] = does[row] == filterTrue, does[row] == filterNull
		same = same && does[row] == does[0]
	}
	var err error
	typ := types.T_bool.ToType()
	switch {
	case same && nulls[0]:
		e.result = vector.NewConstNull(typ, len(ids), e.mp)
	case same:
		e.result, err = vector.NewConstFixed(typ, values[0], len(ids), e.mp)
	default:
		e.result = vector.NewVec(typ, e.mp)
		err = vector.AppendFixedList(e.result, values, nulls, e.mp)
	}
	return e.result, err
}

func (e *FilterChainExecutor) EvalWithoutResultReusing(proc *process.Process, bats []*batch.Batch, mask *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := e.Eval(proc, bats, mask)
	e.result = nil
	return vec, err
}

func (e *FilterChainExecutor) ResetForNextQuery() {}

// Free releases the last result.
func (e *FilterChainExecutor) Free() {
	if e.result != nil {
		e.result.Free(e.mp)
		e.result = nil
	}
}

func (e *FilterChainExecutor) IsColumnExpr() bool { return false }

func (e *FilterChainExecutor) TypeName() string { return "FilterChainExecutor" }
