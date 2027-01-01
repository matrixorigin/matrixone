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

package loopjoin

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const loopJoinAllocationSiteMarkProbe mpool.AllocationSite = 123

type markColumn struct {
	probe, build int32
	typ          types.T
	qualified    bool
}

// Only a direct comparison of like-typed integer columns can bypass the
// expression executor. An outer IS TRUE maps an unknown comparison to false.
func markComparison(term *plan.Expr) (fn *plan.Function, id int32, qualified bool) {
	fn = term.GetF()
	id, _ = function.DecodeOverloadID(fn.GetFunc().GetObj())
	if id == function.ISTRUE && len(fn.Args) == 1 {
		qualified = true
		fn = fn.Args[0].GetF()
		id, _ = function.DecodeOverloadID(fn.GetFunc().GetObj())
	}
	return
}

func markPair(fn *plan.Function, qualified bool) (markColumn, bool) {
	if fn.GetFunc() == nil || len(fn.Args) != 2 {
		return markColumn{}, false
	}
	a, b := fn.Args[0], fn.Args[1]
	left, right := a.GetCol(), b.GetCol()
	if left == nil || right == nil || a.Typ.Id != b.Typ.Id {
		return markColumn{}, false
	}
	if left.RelPos == 1 {
		left, right = right, left
	}
	typ := types.T(a.Typ.Id)
	if left.RelPos != 0 || right.RelPos != 1 || !typ.IsInteger() {
		return markColumn{}, false
	}
	return markColumn{probe: left.ColPos, build: right.ColPos, typ: typ, qualified: qualified}, true
}

func (k markColumn) vector(bat *batch.Batch, pos int32) *vector.Vector {
	if pos < 0 || int(pos) >= len(bat.Vecs) {
		return nil
	}
	v := bat.Vecs[pos]
	if v == nil || v.GetType().Oid != k.typ || v.GetType().TypeSize() != k.typ.TypeLen() ||
		v.HasGrouping() || v.Length() != bat.RowCount() {
		return nil
	}
	return v
}

// A loop MARK can contain a conjunction of (a = b) IS TRUE terms, e.g.
// the final check of a nullable, non-unique foreign key. Only index exact
// column pairs whose complete tuple fits the integer hash map. Preserve
// the expression executor for casts, residuals and other SQL comparisons.
func markColumns(expr *plan.Expr) []markColumn {
	keys, residuals := splitMarkProbe(expr)
	if len(residuals) > 0 {
		return nil
	}
	return keys
}

// splitMarkProbe separates hashable integer equality terms from deterministic,
// non-nullable, build-only residual terms (such as guarded EXISTS predicates
// like ISTRUE(CAST(i.v AS SIGNED) > 0)). Any other residual keeps the ordinary
// expression executor path.
func splitMarkProbe(expr *plan.Expr) ([]markColumn, []*plan.Expr) {
	terms := colexec.SplitAndExprs([]*plan.Expr{expr})
	if len(terms) == 0 {
		return nil, nil
	}
	keys := make([]markColumn, 0, len(terms))
	var residuals []*plan.Expr
	width := 0
	for _, term := range terms {
		fn, id, qualified := markComparison(term)
		if id == function.EQUAL {
			if key, ok := markPair(fn, qualified); ok && len(keys) < 8 && width+key.typ.TypeLen() <= 8 {
				width += key.typ.TypeLen()
				keys = append(keys, key)
				continue
			}
		}
		if term == nil || !term.Typ.NotNullable || !markResidualBuildOnly(term) {
			return nil, nil
		}
		residuals = append(residuals, term)
	}
	if len(keys) == 0 {
		return nil, nil
	}
	return keys, residuals
}

func markResidualBuildOnly(expr *plan.Expr) bool {
	if expr == nil {
		return false
	}
	switch e := expr.Expr.(type) {
	case *plan.Expr_Col:
		return e.Col != nil && e.Col.RelPos == 1
	case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Max:
		return true
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil || function.EvaluationCountMatters(e.F.Func.Obj, e.F.Args...) {
			return false
		}
		for _, arg := range e.F.Args {
			if !markResidualBuildOnly(arg) {
				return false
			}
		}
		return true
	case *plan.Expr_List:
		if e.List == nil {
			return false
		}
		for _, item := range e.List.List {
			if !markResidualBuildOnly(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// A bare equality may yield UNKNOWN. Even a NULL in a later build
// batch can change a negative marker. Check both materialized inputs
// before publishing any result, including columns declared NOT NULL.
func markVectors(keys []markColumn, bat *batch.Batch, probe bool, vecs []*vector.Vector) bool {
	for i, k := range keys {
		pos := k.build
		if probe {
			pos = k.probe
		}
		v := k.vector(bat, pos)
		if v == nil || (!k.qualified && v.HasNull()) {
			return false
		}
		vecs[i] = v
	}
	return true
}

// Hash lookup only selects a candidate. Check its representative against
// the actual integer tuple even on platforms with a different hash backend.
func (ctr *container) sameMarkTuple(keys []markColumn, first uint32, vecs []*vector.Vector, row int) bool {
	probe := ctr.probeIdx + int(first) - 1
	for i, k := range keys {
		if !bytes.Equal(ctr.inBat.Vecs[k.probe].GetRawBytesAt(probe), vecs[i].GetRawBytesAt(row)) {
			return false
		}
	}
	return true
}

// Row i points to a one-based group. Duplicate probe rows share the
// found bit of that group. Group zero is reserved for NULL keys.
type markProbeSlot struct {
	group uint32
	first uint32 // one-based probe row of the first occurrence in the window
	found bool
}

// Index at most one output window of the actual probe, then search it
// once per build batch. This bounds scratch independently of the size
// of the parent table and leaves short writes on the ordinary scan.
// The index is optional. On admission failure, discard the partial work
// before returning to the expression executor. No state survives a call.
func (ctr *container) indexMarkProbe(ap *LoopJoin, proc *process.Process, build []*batch.Batch) (result []markProbeSlot, err error) {
	// Charge hash setup only when we can avoid at least 32 repeated scans.
	const minRows = 32
	if ctr.probeScanValid || ctr.inBat.RowCount()-ctr.probeIdx <= minRows {
		return nil, nil
	}
	keys, residuals := splitMarkProbe(ap.NonEqCond)
	if len(keys) == 0 {
		return nil, nil
	}
	vecs := make([]*vector.Vector, len(keys))
	if !markVectors(keys, ctr.inBat, true, vecs) {
		return nil, nil
	}
	if len(residuals) > 0 {
		// Verify every build batch up front without overwriting probe vecs so we
		// never fall back after evaluating a residual predicate on an earlier batch.
		buildVecs := make([]*vector.Vector, len(keys))
		for _, bat := range build {
			if !markVectors(keys, bat, false, buildVecs) {
				return nil, nil
			}
		}
	}
	n := ctr.emptyProbeChunk(ap, ctr.probeIdx)
	if n <= minRows {
		return nil, nil
	}
	var residualExec colexec.ExpressionExecutor
	if len(residuals) > 0 {
		residualExpr := colexec.RewriteFilterExprList(residuals)
		residualExec, err = colexec.NewExpressionExecutorWithAllocation(proc, residualExpr, ap.conditionAllocation)
		if err != nil {
			return nil, nil
		}
		defer residualExec.Free()
	}
	alloc, err := hashtable.NewAllocationAccountSelection(ap.allocationAccount, hashbuild.HashBuildAllocationOwner,
		hashbuild.HashBuildAllocationSiteHashCell, hashbuild.HashBuildAllocationSiteHashDescriptor)
	if err != nil {
		return nil, nil
	}
	index, err := hashmap.NewIntHashMapWithCapacity(false, proc.Mp(), alloc, n)
	if err != nil {
		return nil, nil
	}
	defer index.Free()
	slots, err := mpool.MakeSliceAccounted[markProbeSlot](n+1, proc.Mp(), ap.allocationAccount,
		hashbuild.HashBuildAllocationOwner, loopJoinAllocationSiteMarkProbe)
	if err != nil {
		return nil, nil
	}
	defer func() {
		if result == nil {
			mpool.FreeSlice(proc.Mp(), slots)
		}
	}()
	clear(slots)
	it := index.NewIterator()
	remaining := 0
	for start := 0; start < n; start += hashmap.UnitLimit {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return nil, err
		}
		groups, valid, err := it.Insert(ctr.probeIdx+start, min(hashmap.UnitLimit, n-start), vecs)
		if err != nil {
			return nil, nil
		}
		for i, g := range groups {
			if valid[i] == 0 {
				continue
			}
			slots[start+i].group = uint32(g)
			if slots[g].first == 0 {
				slots[g].first = uint32(start + i + 1)
				remaining++
			} else if !ctr.sameMarkTuple(keys, slots[g].first, vecs, ctr.probeIdx+start+i) {
				// Distinct probe tuples in the same group need separate answers.
				return nil, nil
			}
		}
	}
	if remaining == 0 {
		return slots, nil
	}
	var matchMask []bool
	var matchedRows []int
	var matchedGroups []uint32
	var dummyLeft *batch.Batch
	if residualExec != nil {
		dummyLeft = batch.NewWithSize(0)
	}
	for _, bat := range build {
		if !markVectors(keys, bat, false, vecs) {
			return nil, nil
		}
		if residualExec == nil {
			for start := 0; start < bat.RowCount(); start += hashmap.UnitLimit {
				if err, canceled := vm.CancelCheck(proc); canceled {
					return nil, err
				}
				groups, valid, err := it.Find(start, min(hashmap.UnitLimit, bat.RowCount()-start), vecs)
				if err != nil {
					return nil, nil
				}
				for i, g := range groups {
					if valid[i] != 0 && g != 0 && !slots[g].found && ctr.sameMarkTuple(keys, slots[g].first, vecs, start+i) {
						slots[g].found = true
						remaining--
						if remaining == 0 {
							// A later UNKNOWN cannot change a positive match.
							return slots, nil
						}
					}
				}
			}
			continue
		}

		// Collect hash-matched build rows for this batch, then evaluate the
		// build-only residual only on those masked rows so unmatched rows are
		// never converted or diagnosed.
		rowCount := bat.RowCount()
		if len(matchMask) < rowCount {
			matchMask = make([]bool, rowCount)
		}
		mask := matchMask[:rowCount]
		clear(mask)
		matchedRows = matchedRows[:0]
		matchedGroups = matchedGroups[:0]
		for start := 0; start < rowCount; start += hashmap.UnitLimit {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return nil, err
			}
			groups, valid, err := it.Find(start, min(hashmap.UnitLimit, rowCount-start), vecs)
			if err != nil {
				return nil, nil
			}
			for i, g := range groups {
				if valid[i] != 0 && g != 0 && !slots[g].found && ctr.sameMarkTuple(keys, slots[g].first, vecs, start+i) {
					row := start + i
					mask[row] = true
					matchedRows = append(matchedRows, row)
					matchedGroups = append(matchedGroups, uint32(g))
				}
			}
		}
		if len(matchedRows) == 0 {
			continue
		}
		dummyLeft.SetRowCount(rowCount)
		resVec, evalErr := residualExec.Eval(proc, []*batch.Batch{dummyLeft, bat}, mask)
		if evalErr != nil {
			return nil, evalErr
		}
		resValues := vector.GenerateFunctionFixedTypeParameter[bool](resVec)
		for idx, row := range matchedRows {
			if keep, isNull := resValues.GetValue(uint64(row)); !isNull && keep {
				g := matchedGroups[idx]
				if !slots[g].found {
					slots[g].found = true
					remaining--
					if remaining == 0 {
						return slots, nil
					}
				}
			}
		}
	}
	return slots, nil
}
