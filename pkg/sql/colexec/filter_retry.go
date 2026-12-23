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

package colexec

import (
	"errors"
	"regexp/syntax"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// FilterRetry is the evaluation order of an operator's filters. The order is
// the given one until a filter fails on a row's value. That filter then moves
// behind the others and is evaluated again on the rows they leave. So a single
// failing filter fails the query only for a row that passes all others. If
// several fail, each on a row that only another failing one would drop, the
// query fails, as it does in any order. A failed filter stays behind for the
// later batches, which likely hold such rows too.
//
// The operator must narrow the batch only after a successful evaluation.
type FilterRetry struct {
	order []int
	// failedAt[i] is the number of rows filter i last failed on in this
	// batch, or -1.
	failedAt []int
	failed   bool
}

// Reset restores the given order, for the operator's next execution.
func (r *FilterRetry) Reset() { r.order = r.order[:0] }

// Begin starts a batch and returns the order of the n filters. Postpone
// changes the returned slice.
func (r *FilterRetry) Begin(n int) []int {
	if len(r.order) != n {
		r.order, r.failedAt = slices.Grow(r.order[:0], n)[:n], slices.Grow(r.failedAt[:0], n)[:n]
		for i := range n {
			r.order[i], r.failedAt[i] = i, -1
		}
		r.failed = false
	} else if r.failed {
		for i := range r.failedAt {
			r.failedAt[i] = -1
		}
		r.failed = false
	}
	return r.order
}

// Retried reports whether filter i has failed in this batch.
func (r *FilterRetry) Retried(i int) bool { return r.failedAt[i] >= 0 }

// Postpone moves the filter at pos, which failed with err on bat's rows (those
// mask selects), behind the others. It reports whether it did: position pos
// then holds the next filter to evaluate. If not, err is the query's error.
// exprs are the expressions of the filters from first on.
func (r *FilterRetry) Postpone(
	proc *process.Process, pos int, err error, exprs []*plan.Expr, first int,
	executor ExpressionExecutor, bat *batch.Batch, mask *bitmap.Bitmap,
) bool {
	i := r.order[pos]
	rows := bat.RowCount()
	if mask != nil {
		rows = mask.Count()
	}
	// Another filter can only help if it has not failed on these rows itself.
	if r.failedAt[i] == rows || !isRowValueError(err) ||
		!slices.ContainsFunc(r.order[pos+1:], func(j int) bool { return r.failedAt[j] != rows }) {
		return false
	}
	if reads, again := canEvaluateAgain(exprs[i-first]); !reads || !again {
		return false
	}
	// The filters behind it now run although this one failed. One with an effect
	// must not: the query may still fail, and the effect would remain.
	for _, j := range r.order[pos+1:] {
		if _, again := canEvaluateAgain(exprs[j-first]); !again {
			return false
		}
	}
	// The failed evaluation may have left warnings with the statement, and the
	// next one would add them again: see whether it has any.
	probe := &process.WarningProbe{}
	child := proc.NewNoContextChildProc(0)
	child.Ctx = proc.Ctx
	child.WarningSink = probe
	if _, again := executor.Eval(child, []*batch.Batch{bat}, mask); !isRowValueError(again) || probe.Warned() ||
		failsWithoutRow(child, executor, bat) {
		return false
	}
	r.failedAt[i], r.failed = rows, true
	copy(r.order[pos:], r.order[pos+1:])
	r.order[len(r.order)-1] = i
	return true
}

// failsWithoutRow reports whether the filter fails even if all columns are NULL.
// The error is then about a fixed part of the filter, such as an overflow
// between literals or an invalid pattern, and no other filter can prevent it.
func failsWithoutRow(proc *process.Process, executor ExpressionExecutor, bat *batch.Batch) bool {
	nulls := batch.NewWithSize(len(bat.Vecs))
	for i, vec := range bat.Vecs {
		if vec != nil {
			nulls.Vecs[i] = vector.NewConstNull(*vec.GetType(), 1, proc.Mp())
		}
	}
	nulls.SetRowCount(1)
	defer nulls.Clean(proc.Mp())
	_, err := executor.Eval(proc, []*batch.Batch{nulls}, nil)
	return err != nil
}

// isRowValueError reports whether err is about a value in a row, which another
// filter may drop, and not about the statement or its resources.
func isRowValueError(err error) bool {
	code, ok := moerr.GetMoErrCode(err)
	if !ok {
		// REGEXP and most regexp functions return the parser's error.
		var pattern *syntax.Error
		return errors.As(err, &pattern)
	}
	switch code {
	case moerr.ErrDivByZero, moerr.ErrOutOfRange, moerr.ErrDataTruncated, moerr.ErrInvalidArg,
		moerr.ErrInvalidInput, moerr.ErrTruncatedWrongValue, moerr.ErrTruncatedWrongValueForField,
		moerr.ErrEnumSetValueTruncated, moerr.ErrWrongDatetimeSpec, moerr.ErrRegexpIllegalArgument,
		moerr.ErrCannotConvertString, moerr.ErrInvalidBitwiseOperandsSize,
		moerr.ErrInvalidTypeForJSON, moerr.ErrInvalidJSONCharset, moerr.ErrInvalidJSONPathWildcard:
		return true
	}
	return false
}

// canEvaluateAgain reports whether expr reads a column, and whether it has no
// effect besides its result. An error of an expression that reads no column
// does not depend on the rows.
func canEvaluateAgain(expr *plan.Expr) (readsColumn, again bool) {
	if expr == nil {
		return false, false
	}
	var args []*plan.Expr
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		return true, true
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Fold:
		return false, true
	case *plan.Expr_List:
		args = e.List.GetList()
	case *plan.Expr_F:
		if !function.IsEffectFreeCall(e.F) {
			return false, false
		}
		args = e.F.Args
	default:
		return false, false
	}
	for _, arg := range args {
		reads, ok := canEvaluateAgain(arg)
		if !ok {
			return false, false
		}
		readsColumn = readsColumn || reads
	}
	return readsColumn, true
}
