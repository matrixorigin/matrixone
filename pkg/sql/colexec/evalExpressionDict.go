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
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// dictMembershipMinRows is the smallest batch for which IN is evaluated per
// dictionary entry; the lookups of fewer rows cost less than the set-up.
const dictMembershipMinRows = 64

// dictEval holds the scratch of evaluating a function over a dictionary
// (FunctionExpressionExecutor.evalOnDict). It is allocated from the
// expression's pool on first use, reused across batches, and freed with the
// expression or at the next query.
type dictEval struct {
	// entries holds the dictionary entries the rows use, when they are not
	// all of them, for a column of a fixed-size type.
	entries *vector.Vector
	// descriptors is the same for a column of strings: they point into the
	// dictionary, so no string is copied, however long.
	descriptors []types.Varlena
	// view is the read-only view of the dictionary being evaluated.
	view   vector.Vector
	result vector.FunctionResultWrapper
	params []*vector.Vector
	rows   []int64
}

func (d *dictEval) free(mp *mpool.MPool) {
	if d.entries != nil {
		d.entries.Free(mp)
		d.entries = nil
	}
	if d.result != nil {
		d.result.Free()
		d.result = nil
	}
	d.params, d.rows, d.descriptors = nil, nil, nil
	d.view = vector.Vector{}
}

// evalOnDict evaluates the function once per dictionary entry when its only
// row-aligned argument is a NULL-free DICT vector and its others are
// constants or the fixed list of an IN: the call sees the entries the rows
// use, and each row takes the result of its entry. It reports false, having
// done nothing, when the call does not take this path. Only the entries some
// row uses are evaluated, so an entry no row holds cannot raise an error the
// rows would not. A call whose result may vary between equal arguments
// (volatile, time-dependent, with row-scoped diagnostics) is never evaluated
// this way.
func (expr *FunctionExpressionExecutor) evalOnDict(proc *process.Process, rowCount int) (*vector.Vector, bool, error) {
	if expr.volatile || expr.timeDependent || expr.rowScopedDiagnostics || expr.allocatesResult ||
		expr.outputFn != nil || expr.textRows != nil ||
		expr.hasScalarIntegerArgumentSource() || expr.hasScalarDiagnosticValue() {
		return nil, false, nil
	}
	switch expr.fid {
	case function.IFF, function.CASE, function.COALESCE, function.ELT:
		return nil, false, nil
	}
	var dict *vector.Vector
	membership := false
	for i, p := range expr.parameterResults {
		if p == nil {
			return nil, false, nil
		}
		if p.IsConst() {
			continue
		}
		if !p.IsDict() || p.HasNull() || p.Length() != rowCount || dict != nil && p != dict {
			if rowCount >= dictMembershipMinRows && i == 1 && (expr.fid == function.IN || expr.fid == function.NOT_IN) && p == expr.fixedMembershipList() {
				// The list is the same for every row, whatever its length.
				membership = true
				continue
			}
			return nil, false, nil
		}
		dict = p
	}
	if dict == nil {
		return nil, false, nil
	}
	if membership && 2*dict.DictLen() > rowCount {
		// A lookup per row costs less, or may: do not look at the rows to
		// find out.
		return nil, false, nil
	}
	codes := dict.DictCodes()
	var used [4]uint64
	for _, c := range codes {
		used[c>>6] |= 1 << (c & 63)
	}
	n := bits.OnesCount64(used[0]) + bits.OnesCount64(used[1]) + bits.OnesCount64(used[2]) + bits.OnesCount64(used[3])
	if 2*n > rowCount {
		return nil, false, nil
	}
	d := &expr.dictEval
	view := &d.view
	dict.DictEntries(view)
	entries := view
	// slot maps a code to its entry's row in entries.
	var slot [256]int64
	if n < view.Length() {
		sels := d.rows[:0]
		for c := 0; c < view.Length(); c++ {
			if used[c>>6]&(1<<(c&63)) != 0 {
				slot[c] = int64(len(sels))
				sels = append(sels, int64(c))
			}
		}
		d.rows = sels
		if view.GetType().IsVarlen() {
			all, area := vector.DictVarlenaEntries(dict)
			d.descriptors = d.descriptors[:0]
			for _, c := range sels {
				d.descriptors = append(d.descriptors, all[c])
			}
			*view = *vector.NewVecWithData(*view.GetType(), n, types.EncodeSlice(d.descriptors), area, nil)
		} else {
			if d.entries == nil {
				d.entries = vector.NewVec(*view.GetType(), expr.m)
			}
			d.entries.ResetWithSameType()
			d.entries.SetType(*view.GetType())
			if err := d.entries.Union(view, sels, expr.m); err != nil {
				return nil, false, err
			}
			entries = d.entries
		}
	} else {
		for c := range slot[:view.Length()] {
			slot[c] = int64(c)
		}
	}

	d.params = append(d.params[:0], expr.parameterResults...)
	for i, p := range d.params {
		if p == dict {
			d.params[i] = entries
		}
	}
	if d.result == nil {
		d.result = vector.NewFunctionResultWrapper(expr.resultType, expr.m)
	}
	expr.resetResultType(d.result)
	if err := d.result.PreExtendAndReset(n); err != nil {
		return nil, false, err
	}
	expr.publishArgumentIsBin(d.result)
	err := expr.evalFn(expr.semanticParameterVectors(d.params), d.result, proc, n)
	// The view points into the batch's dictionary: drop it with the call.
	d.view = vector.Vector{}
	clear(d.params)
	if err != nil {
		return nil, false, err
	}
	entryResult := d.result.GetResultVector()

	expr.resetResultType(expr.resultVector)
	if err := expr.resultVector.PreExtendAndReset(rowCount); err != nil {
		return nil, false, err
	}
	result := expr.resultVector.GetResultVector()
	if result.IsReadOnly() {
		return nil, false, nil
	}
	result.SetType(*entryResult.GetType())
	result.ResetWithSameType()
	if cap(d.rows) < rowCount {
		d.rows = make([]int64, rowCount)
	}
	rows := d.rows[:rowCount]
	for i, c := range codes {
		rows[i] = slot[c]
	}
	if err := result.Union(entryResult, rows, expr.m); err != nil {
		return nil, false, err
	}
	return result, true, nil
}
