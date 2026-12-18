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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Value picks f(x).1, ..., f(x).N of one script call built together share
// one evaluation: the call's arguments and its multi-value logic run once per
// row, and each pick returns its value. "Together" is one root expression,
// whose memoRootExpressionExecutor starts a new batch on each evaluation, or
// an owner's expression lists bound with BindValuePicks (a projection, a
// filter's predicates, a group's keys and aggregate arguments), whose owner
// starts each batch. Python calls are not shared: their worker returns only
// the picked value.
//
// Picks are grouped only when their arguments call no volatile function:
// f(nextval('s')).1 and f(nextval('s')).2 are two calls as written. The
// picks f(x).* spreads into are separate calls then too. A pick is volatile
// itself (a script call is), so a pick in another one's arguments keeps
// that one apart.

// ValuePicks groups the value picks of an owner's expression lists that
// share one evaluation. The owner calls NewBatch before evaluating its lists
// on a batch. A nil ValuePicks groups nothing; its methods do nothing.
type ValuePicks struct {
	groups map[*plan.Function]*valueCallGroup
	states []*valueCallState
}

// BindValuePicks groups the value picks of exprs, the expressions of the
// lists an owner builds with it and evaluates on the same batches.
func BindValuePicks(exprs ...*plan.Expr) *ValuePicks {
	picks := &ValuePicks{}
	picks.groups = bindValueCalls(picks, exprs...)
	if picks.groups == nil {
		return nil
	}
	return picks
}

// NewBatch forgets the results of the previous batch.
func (p *ValuePicks) NewBatch() {
	if p == nil {
		return
	}
	for _, state := range p.states {
		state.newBatch()
	}
}

// Compact keeps the results of the rows rows selects, renumbered in order,
// for an owner that compacts the batch it evaluates.
func (p *ValuePicks) Compact(rows *bitmap.Bitmap) error {
	if p == nil {
		return nil
	}
	for _, state := range p.states {
		if err := state.compact(rows); err != nil {
			return err
		}
	}
	return nil
}

// valueCallGroup is the picks of exprs that share one evaluation.
type valueCallGroup struct {
	state *valueCallState
	// picks: the owner of a list starts each batch, not the root (nil).
	picks *ValuePicks
}

// bindValueCalls maps each script value pick in exprs that differs only in
// the value it picks from another one (function.SameValueCall) and whose
// arguments call no volatile function to their group. It is nil when there
// is none.
func bindValueCalls(picks *ValuePicks, exprs ...*plan.Expr) map[*plan.Function]*valueCallGroup {
	var calls []*plan.Function
	// visit reports whether expr calls a volatile function.
	var visit func(*plan.Expr) bool
	visit = func(expr *plan.Expr) bool {
		if expr == nil {
			return false
		}
		volatile := false
		switch t := expr.Expr.(type) {
		case *plan.Expr_F:
			for _, arg := range t.F.Args {
				volatile = visit(arg) || volatile
			}
			// A STRICT routine's values are not shared: its calls skip the
			// rows with a NULL argument, so each value is its own call.
			if t.F.ValueIndex > 0 && !volatile &&
				(t.F.RoutineCall == nil || function.IsScriptLanguage(t.F.RoutineCall.Language) && !function.StrictRoutineCall(t.F)) {
				calls = append(calls, t.F)
			}
			ov, ok := function.GetFunctionByIdWithoutError(t.F.GetFunc().GetObj())
			volatile = volatile || !ok || ov.IsVolatile()
		case *plan.Expr_List:
			for _, item := range t.List.List {
				volatile = visit(item) || volatile
			}
		}
		return volatile
	}
	for _, expr := range exprs {
		visit(expr)
	}
	var groups map[*plan.Function]*valueCallGroup
	for i, f := range calls {
		if groups[f] != nil {
			continue
		}
		for _, other := range calls[i+1:] {
			if groups[other] != nil || !function.SameValueCall(f, other) {
				continue
			}
			if groups == nil {
				groups = make(map[*plan.Function]*valueCallGroup)
			}
			if groups[f] == nil {
				groups[f] = &valueCallGroup{picks: picks}
			}
			groups[other] = groups[f]
		}
	}
	return groups
}

// valueCallState is the shared evaluation of a group: leader, the executor
// of its first pick, evaluates the call, and call holds the other values.
//
// Each row is evaluated at most once per batch, so the picks of a row agree
// even when the function is not deterministic. The first request after a new
// batch evaluates its rows. A later request for a subset of the evaluated
// rows reuses the results; one with other rows evaluates only those, and the
// results become the union of both. A row no request asks for is never
// evaluated. The results replaced stay valid, as an earlier request may still
// hold them (CASE holds every branch), until the next batch.
type valueCallState struct {
	leader *FunctionExpressionExecutor
	call   *function.ValueCall
	// pick is the leader's value (0-based).
	pick  int
	types []types.Type
	// values are the row-aligned results of the evaluated rows.
	values []*vector.Vector
	// own holds the values but the leader's after an evaluation over a
	// subset of the rows: call's compact results scattered back.
	own []vector.FunctionResultWrapper
	// merged holds the values after a later request added rows: the earlier
	// results (old) with the new rows' (missing).
	merged  []vector.FunctionResultWrapper
	old     []*vector.Vector
	missing bitmap.Bitmap
	// retired are replaced results, freed at the next batch.
	retired []vector.FunctionResultWrapper
	// rows evaluated: all of them, or rows.
	rows      bitmap.Bitmap
	all       bool
	evaluated bool
	// full: the last evaluation was of every row, so the values but the
	// leader's are call's, not own.
	full bool
	// isMerged: values are merged.
	isMerged bool
	// reset: reset for the next query and not evaluated since; the picks
	// each reset the group, which resets the leader once.
	reset bool
	refs  refs.LockedCount
}

func newValueCallState(leader *FunctionExpressionExecutor, call *function.ValueCall, f *plan.Function) *valueCallState {
	n := len(f.ReturnTypes)
	s := &valueCallState{
		leader: leader,
		call:   call,
		pick:   int(f.ValueIndex) - 1,
		types:  make([]types.Type, n),
		values: make([]*vector.Vector, n),
		own:    make([]vector.FunctionResultWrapper, n),
		merged: make([]vector.FunctionResultWrapper, n),
		old:    make([]*vector.Vector, n),
		refs:   1,
	}
	for i, typ := range f.ReturnTypes {
		s.types[i] = types.MustTypeFromPlan(*typ)
	}
	return s
}

// newBatch forgets the results, which no reader holds any more.
func (s *valueCallState) newBatch() {
	s.evaluated = false
	for _, r := range s.retired {
		r.Free()
	}
	s.retired = s.retired[:0]
}

func (s *valueCallState) covers(selectList *bitmap.Bitmap, rowCount int) bool {
	return s.evaluated && (s.all || selectList != nil && !selectList.AnySetNotIn(&s.rows, 0, uint64(rowCount)))
}

func (s *valueCallState) eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) error {
	if len(batches) == 0 {
		batches = []*batch.Batch{batch.EmptyForConstFoldBatch}
	}
	rowCount := expressionRowCount(batches)
	if s.covers(selectList, rowCount) {
		return nil
	}
	s.reset = false
	if !s.evaluated {
		if err := s.evalRows(proc, batches, selectList, rowCount); err != nil {
			return err
		}
		s.isMerged = false
		s.all = selectedRowCount(selectList, rowCount) == rowCount
		if !s.all {
			if err := s.rows.InitWith(selectList, s.leader.m); err != nil {
				return err
			}
		}
		s.evaluated = true
		return nil
	}

	// Evaluate the requested rows not evaluated yet, missing, and merge.
	copy(s.old, s.values)
	s.retire()
	s.evaluated = false
	if err := s.missing.InitWithSize(int64(rowCount), s.leader.m); err != nil {
		return err
	}
	s.missing.OrBounded(&s.rows, int64(rowCount))
	s.missing.Negate()
	if selectList != nil {
		s.missing.And(selectList)
	}
	if err := s.evalRows(proc, batches, &s.missing, rowCount); err != nil {
		return err
	}
	for i := range s.values {
		if s.merged[i] == nil {
			s.merged[i] = vector.NewFunctionResultWrapper(s.types[i], s.leader.m)
		}
		if err := s.merged[i].PreExtendAndReset(rowCount); err != nil {
			return err
		}
		vec := s.merged[i].GetResultVector()
		vec.ResetWithSameType()
		if err := mergeRows(vec, s.old[i], s.values[i], &s.missing, rowCount, s.leader.m); err != nil {
			return err
		}
		s.values[i] = vec
	}
	s.isMerged = true
	s.rows.Or(&s.missing)
	s.all = s.rows.CountRange(0, uint64(rowCount)) == rowCount
	s.evaluated = true
	return nil
}

// evalRows evaluates the call on the rows selectList selects into values.
func (s *valueCallState) evalRows(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap, rowCount int) error {
	result, err := s.leader.Eval(proc, batches, selectList)
	if err != nil {
		return err
	}
	// The leader evaluated as FunctionExpressionExecutor.Eval does: no row
	// selected, nothing evaluated; all selected, full-length results; some,
	// compact results it scatters back. A multi-value call is volatile, so it
	// is never folded.
	selected := selectedRowCount(selectList, rowCount)
	s.full = selected > 0 && selected == rowCount
	for i := range s.values {
		switch {
		case i == s.pick:
			s.values[i] = result
		case s.full:
			s.values[i] = s.call.Result(i)
		default:
			if s.own[i] == nil {
				s.own[i] = vector.NewFunctionResultWrapper(s.types[i], s.leader.m)
			}
			if err := s.own[i].PreExtendAndReset(rowCount); err != nil {
				return err
			}
			vec := s.own[i].GetResultVector()
			if selected == 0 {
				vec.SetAllNulls(rowCount)
				vec.SetLength(rowCount)
			} else {
				vec.ResetWithSameType()
				if err := vec.ScatterByMaskTakingArea(s.call.Result(i), selectList, rowCount, s.leader.m); err != nil {
					return err
				}
			}
			s.values[i] = vec
		}
	}
	return nil
}

// mergeRows appends to dst the rowCount rows of fresh where fromFresh has
// them, and of old elsewhere.
func mergeRows(dst, old, fresh *vector.Vector, fromFresh *bitmap.Bitmap, rowCount int, mp *mpool.MPool) error {
	for start := 0; start < rowCount; {
		in := fromFresh.Contains(uint64(start))
		end := start + 1
		for end < rowCount && fromFresh.Contains(uint64(end)) == in {
			end++
		}
		src := old
		if in {
			src = fresh
		}
		if err := dst.UnionBatch(src, int64(start), end-start, nil, mp); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// compact keeps the results of the rows rows selects, renumbered in order:
// the batch was compacted to them.
func (s *valueCallState) compact(rows *bitmap.Bitmap) error {
	if !s.evaluated {
		return nil
	}
	copy(s.old, s.values)
	s.retire()
	s.evaluated = false
	count := rows.Count()
	for i := range s.values {
		if s.merged[i] == nil {
			s.merged[i] = vector.NewFunctionResultWrapper(s.types[i], s.leader.m)
		}
		if err := s.merged[i].PreExtendAndReset(count); err != nil {
			return err
		}
		vec := s.merged[i].GetResultVector()
		vec.ResetWithSameType()
		if err := vec.UnionByMask(s.old[i], rows, s.leader.m); err != nil {
			return err
		}
		s.values[i] = vec
	}
	s.isMerged = true
	if !s.all {
		s.rows.RemapMaskOrdered(rows, false)
	}
	s.evaluated = true
	return nil
}

// retire keeps the results the picks returned for their readers until the
// next batch, and gives the next evaluation new ones.
func (s *valueCallState) retire() {
	if s.isMerged {
		for i, r := range s.merged {
			s.retired = append(s.retired, r)
			s.merged[i] = nil
		}
		return
	}
	s.retired = append(s.retired, s.leader.resultVector)
	s.leader.resultVector = vector.NewFunctionResultWrapper(s.leader.resultType, s.leader.m)
	for i := range s.values {
		if i == s.pick {
			continue
		}
		if s.full {
			s.retired = append(s.retired, s.call.DetachResult(i))
		} else {
			s.retired = append(s.retired, s.own[i])
			s.own[i] = nil
		}
	}
}

func (s *valueCallState) resetForNextQuery() {
	if s.reset {
		return
	}
	s.newBatch()
	s.leader.ResetForNextQuery()
	s.reset = true
}

func (s *valueCallState) free() {
	s.newBatch()
	s.leader.Free()
	s.leader = nil
	for _, results := range [][]vector.FunctionResultWrapper{s.own, s.merged} {
		for i, r := range results {
			if r != nil {
				r.Free()
				results[i] = nil
			}
		}
	}
	s.rows.Free()
	s.missing.Free()
}

// valuePickExecutor is a pick f(x).k of a group: value pick (0-based) of
// the group's evaluation, read only, valid until the group's next batch.
type valuePickExecutor struct {
	state *valueCallState
	pick  int
}

func (expr *valuePickExecutor) Eval(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	if err := expr.state.eval(proc, batches, selectList); err != nil {
		return nil, err
	}
	return expr.state.values[expr.pick], nil
}

func (expr *valuePickExecutor) EvalWithoutResultReusing(proc *process.Process, batches []*batch.Batch, selectList *bitmap.Bitmap) (*vector.Vector, error) {
	vec, err := expr.Eval(proc, batches, selectList)
	if err != nil {
		return nil, err
	}
	return vec.Dup(expr.state.leader.m)
}

func (expr *valuePickExecutor) ResetForNextQuery() { expr.state.resetForNextQuery() }

func (expr *valuePickExecutor) Free() {
	if expr.state.refs.TryRelease() {
		expr.state.free()
	}
}

func (expr *valuePickExecutor) IsColumnExpr() bool { return false }
func (expr *valuePickExecutor) TypeName() string   { return "value pick" }
