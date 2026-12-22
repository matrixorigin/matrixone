// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dependent

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// canFilterBatch reports whether filter can be evaluated over a whole batch
// instead of row by row: integer comparisons of input columns with columns,
// captured values and constants, and ANDs of them. They cannot fail, warn,
// suspend or share a memo, so neither the order of several such filters nor
// the rows they are evaluated on can be observed.
func canFilterBatch(filter *plan.Expr) bool {
	fn := filter.GetF()
	if filter.AuxId < 0 || fn == nil || fn.Func == nil || len(fn.Args) < 2 {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.AND:
		for _, arg := range fn.Args {
			if !canFilterBatch(arg) {
				return false
			}
		}
		return true
	case function.EQUAL, function.NOT_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL, function.LESS_THAN, function.LESS_EQUAL:
		a, b := fn.Args[0], fn.Args[1]
		return len(fn.Args) == 2 && a.Typ.Id == b.Typ.Id &&
			isTotalInteger(a) && isTotalInteger(b) && (readsInput(a) || readsInput(b))
	}
	return false
}

// isTotalInteger reports whether expr is an integer column, captured value or
// constant, or a cast of one to an integer type that holds all its values.
func isTotalInteger(expr *plan.Expr) bool {
	if expr.AuxId < 0 || !types.T(expr.Typ.Id).IsInteger() {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		return e.Col.RelPos == 0
	case *plan.Expr_Slot, *plan.Expr_Lit:
		return true
	}
	source := castSource(expr)
	return source != nil && isTotalInteger(source) &&
		integerContains(types.T(expr.Typ.Id), types.T(source.Typ.Id))
}

// readsInput reports whether expr, a total integer, reads an input column.
func readsInput(expr *plan.Expr) bool {
	for source := castSource(expr); source != nil; source = castSource(expr) {
		expr = source
	}
	return expr.GetCol() != nil
}

func castSource(expr *plan.Expr) *plan.Expr {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 {
		return nil
	}
	if id, _ := function.DecodeOverloadID(fn.Func.Obj); id != function.CAST {
		return nil
	}
	return fn.Args[0]
}

// integerContains reports whether target holds every value of source.
func integerContains(target, source types.T) bool {
	if target == source {
		return true
	}
	return target.TypeLen() > source.TypeLen() &&
		(source.IsUnsignedInt() || target.IsSignedInt())
}

// selectBatch sets mask to the input rows that pass every filter. The caller
// frees mask, also after an error.
func (c *cursor) selectBatch(filters []*plan.Expr, mask *bitmap.Bitmap) error {
	for i, filter := range filters {
		if i == 0 {
			if err := c.evalBatchFilter(filter, mask); err != nil {
				return err
			}
			continue
		}
		if mask.IsEmpty() {
			return nil
		}
		var next bitmap.Bitmap
		err := c.evalBatchFilter(filter, &next)
		if err == nil {
			mask.And(&next)
		}
		next.Free()
		if err != nil {
			return err
		}
	}
	return nil
}

// evalBatchFilter sets mask to the input rows that pass filter. Intermediate
// results, such as the values of a cast, cover the whole batch: at most 8192
// rows, and only until it returns. copyInput falls back to single rows if there
// is no memory for them.
func (c *cursor) evalBatchFilter(filter *plan.Expr, mask *bitmap.Bitmap) error {
	if err := visitInputColumns(filter, func(col *plan.ColRef) error {
		if col.ColPos < 0 || int(col.ColPos) >= len(c.input.Vecs) {
			return moerr.NewInternalErrorNoCtx("dependent input row or column")
		}
		return nil
	}); err != nil {
		return err
	}
	r := c.region
	mp := r.execution.allocation
	exec, err := colexec.NewExpressionExecutorWithAllocation(r.proc, filter, mp)
	if err != nil {
		return err
	}
	defer exec.Free()
	v, err := exec.Eval(r.proc, []*batch.Batch{c.input}, nil)
	if err != nil {
		return err
	}
	return colexec.InitBoolSelection(mask, v, c.input.RowCount(), mp)
}
