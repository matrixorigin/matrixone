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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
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

// filterRows is how many rows of a batch are filtered together. It bounds the
// intermediate results, such as the values of a cast, to less memory than the
// row by row path takes for its frames.
const filterRows = 128

// comparesSlot reports whether filters are one comparison of an input column
// with a captured value. It has no intermediate result, so it can take a whole
// batch at once.
func comparesSlot(filters []*plan.Expr) bool {
	if len(filters) != 1 {
		return false
	}
	args := filters[0].GetF().Args
	return len(args) == 2 && (args[0].GetCol() != nil && args[1].GetSlot() != nil ||
		args[0].GetSlot() != nil && args[1].GetCol() != nil)
}

// selectBatch sets mask to the input rows that pass every filter. The caller
// frees mask, also after an error.
func (c *cursor) selectBatch(filters []*plan.Expr, mask *bitmap.Bitmap) error {
	rows := c.input.RowCount()
	part := &batch.Batch{Vecs: make([]*vector.Vector, len(c.input.Vecs))}
	for _, filter := range filters {
		if err := visitInputColumns(filter, func(col *plan.ColRef) error {
			if col.ColPos < 0 || int(col.ColPos) >= len(c.input.Vecs) {
				return moerr.NewInternalErrorNoCtx("dependent input row or column")
			}
			part.Vecs[col.ColPos] = c.input.Vecs[col.ColPos]
			return nil
		}); err != nil {
			return err
		}
	}
	f := batchFilters{cursor: c, filters: filters, execs: make([]colexec.ExpressionExecutor, len(filters))}
	defer f.free()
	if rows <= filterRows || comparesSlot(filters) {
		return f.eval(c.input, mask)
	}
	if err := mask.InitWithSize(int64(rows), c.region.execution.allocation); err != nil {
		return err
	}
	var kept bitmap.Bitmap
	defer kept.Free()
	for start := 0; start < rows; start += filterRows {
		end := min(start+filterRows, rows)
		for i, vec := range part.Vecs {
			if vec == nil {
				continue
			}
			var err error
			if part.Vecs[i], err = c.input.Vecs[i].WindowByLogicalRows(start, end); err != nil {
				return err
			}
		}
		part.SetRowCount(end - start)
		if err := f.eval(part, &kept); err != nil {
			return err
		}
		if kept.Count() == end-start {
			mask.AddRange(uint64(start), uint64(end))
			continue
		}
		for it := kept.Iterator(); it.HasNext(); {
			mask.Add(uint64(start) + it.Next())
		}
	}
	return nil
}

// batchFilters keeps the executors of a node's filters for the parts of one
// batch.
type batchFilters struct {
	cursor  *cursor
	filters []*plan.Expr
	execs   []colexec.ExpressionExecutor
}

func (f *batchFilters) free() {
	for _, exec := range f.execs {
		if exec != nil {
			exec.Free()
		}
	}
}

// eval sets mask to the rows of input that pass every filter.
func (f *batchFilters) eval(input *batch.Batch, mask *bitmap.Bitmap) error {
	r := f.cursor.region
	mp := r.execution.allocation
	var next bitmap.Bitmap
	defer next.Free()
	for i, filter := range f.filters {
		if f.execs[i] == nil {
			exec, err := colexec.NewExpressionExecutorWithAllocation(r.proc, filter, mp)
			if err != nil {
				return err
			}
			f.execs[i] = exec
		}
		v, err := f.execs[i].Eval(r.proc, []*batch.Batch{input}, nil)
		if err != nil {
			return err
		}
		if i == 0 {
			err = colexec.InitBoolSelection(mask, v, input.RowCount(), mp)
		} else if err = colexec.InitBoolSelection(&next, v, input.RowCount(), mp); err == nil {
			mask.And(&next)
		}
		if err != nil {
			return err
		}
		if mask.IsEmpty() {
			return nil
		}
	}
	return nil
}
