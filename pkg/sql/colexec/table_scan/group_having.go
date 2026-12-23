// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GroupHaving describes the aggregation directly above a scan that groups by
// the leading primary key column. The scan uses it to drop the rows of a group
// that is complete in one block and fails HAVING; all other rows go up
// unchanged. It is read-only and shared by the parallel scans.
type GroupHaving struct {
	Key    int                             // column of the scan to group by
	Aggs   []aggexec.AggFuncExecExpression // all aggregates, over the scan's columns
	Having []*plan.Expr                    // over the group key, then the aggregates
}

const (
	// A test that drops less than a tenth of its rows costs more than it saves.
	groupHavingMinDrop = 10
	// After such tests the scan skips 2, 4, ... batches, at most 256.
	groupHavingMaxBackoff = 8
)

type groupHavingState struct {
	args    []colexec.ExprEvalVector
	having  []colexec.ExpressionExecutor
	groups  []uint64 // 1-based run of each row
	starts  []int    // first row of each run
	pass    []bool   // per run
	rows    []int64  // rows to keep
	input   *batch.Batch
	off     bool // failed once: leave the error, if it is one, to the aggregation
	skip    int  // batches to pass without a test
	backoff int
	tested  int64
	dropped int64
}

// applyGroupHaving runs after every other filter of the scan: the rows left in
// the batch are the rows the aggregation gets.
func (tableScan *TableScan) applyGroupHaving(proc *process.Process) error {
	s := &tableScan.ctr.having
	if s.off {
		return nil
	}
	if r, ok := tableScan.Reader.(engine.KeyRunReader); !ok || !r.LastReadHasKeyRuns() {
		return nil
	}
	if s.skip > 0 {
		s.skip--
		return nil
	}
	bat := tableScan.ctr.buf
	count := bat.RowCount()
	keep, err := tableScan.selectGroupHaving(proc, bat)
	if err != nil {
		// The aggregation may never compute this group, for example under a
		// LIMIT. If it does, it meets the same error.
		s.off = true
		s.free()
		return nil
	}
	s.tested += int64(count)
	s.dropped += int64(count - keep)
	if (count-keep)*groupHavingMinDrop < count {
		s.backoff = min(s.backoff+1, groupHavingMaxBackoff)
		s.skip = 1 << s.backoff
	} else {
		s.backoff = 0
	}
	if keep == count {
		return nil
	}
	return shrinkPopulatedVecs(bat, s.rows, tableScan.mp(proc))
}

// selectGroupHaving returns how many rows to keep; if not all, s.rows lists
// them. The groups of the first and the last row may continue in other blocks,
// so they always stay.
func (tableScan *TableScan) selectGroupHaving(proc *process.Process, bat *batch.Batch) (int, error) {
	s, spec := &tableScan.ctr.having, tableScan.GroupHaving
	count := bat.RowCount()
	key := bat.Vecs[spec.Key]
	if count < 3 || key.IsConst() || key.Length() != count || key.GetNulls().Any() || !s.findRuns(key) {
		return count, nil
	}
	runs := len(s.starts)
	if runs < 3 {
		return count, nil
	}
	if s.having == nil {
		if err := s.prepare(proc, spec); err != nil {
			return 0, err
		}
	}
	if err := s.evaluate(proc, spec, bat, runs); err != nil {
		return 0, err
	}
	s.rows = s.rows[:0]
	for run := range runs {
		if run != 0 && run != runs-1 && !s.pass[run] {
			continue
		}
		end := count
		if run+1 < runs {
			end = s.starts[run+1]
		}
		for row := s.starts[run]; row < end; row++ {
			s.rows = append(s.rows, int64(row))
		}
	}
	return len(s.rows), nil
}

func (s *groupHavingState) prepare(proc *process.Process, spec *GroupHaving) (err error) {
	for i := range spec.Aggs {
		arg, err := colexec.MakeEvalVector(proc, spec.Aggs[i].GetArgExpressions())
		if err != nil {
			return err
		}
		s.args = append(s.args, arg)
	}
	s.having, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, spec.Having)
	return err
}

// evaluate sets s.pass for every run with the executors the aggregation and
// its filter use, so the values and the errors are theirs.
func (s *groupHavingState) evaluate(proc *process.Process, spec *GroupHaving, bat *batch.Batch, runs int) (err error) {
	mp := proc.Mp()
	if s.input == nil {
		s.input = batch.NewWithSize(1 + len(spec.Aggs))
	}
	defer func() {
		for i, vec := range s.input.Vecs {
			if vec != nil {
				vec.Free(mp)
				s.input.Vecs[i] = nil
			}
		}
	}()
	key := vector.NewVec(*bat.Vecs[spec.Key].GetType(), mp)
	s.input.Vecs[0] = key
	s.rows = s.rows[:0]
	for _, start := range s.starts {
		s.rows = append(s.rows, int64(start))
	}
	if err = key.Union(bat.Vecs[spec.Key], s.rows, mp); err != nil {
		return err
	}
	for i := range spec.Aggs {
		for j, executor := range s.args[i].Executor {
			if s.args[i].Vec[j], err = executor.Eval(proc, []*batch.Batch{bat}, nil); err != nil {
				return err
			}
		}
		if s.input.Vecs[1+i], err = s.aggregate(proc, spec, i, runs); err != nil {
			return err
		}
	}
	s.input.SetRowCount(runs)

	s.pass = s.pass[:0]
	for range runs {
		s.pass = append(s.pass, true)
	}
	for _, executor := range s.having {
		vec, err := executor.Eval(proc, []*batch.Batch{s.input}, nil)
		if err != nil {
			return err
		}
		if !vec.GetType().IsBoolean() {
			return moerr.NewInvalidInput(proc.Ctx, "filter condition is not boolean")
		}
		if vec.IsConst() {
			if vec.IsConstNull() || !vector.GetFixedAtNoTypeCheck[bool](vec, 0) {
				clear(s.pass)
			}
			continue
		}
		nulls := vec.GetNulls()
		for run, ok := range vector.MustFixedColNoTypeCheck[bool](vec)[:runs] {
			s.pass[run] = s.pass[run] && ok && !nulls.Contains(uint64(run))
		}
	}
	return nil
}

func (s *groupHavingState) aggregate(proc *process.Process, spec *GroupHaving, i, runs int) (*vector.Vector, error) {
	mp, expr := proc.Mp(), &spec.Aggs[i]
	args := expr.GetArgExpressions()
	typs := make([]types.Type, len(args))
	for j := range args {
		typs[j] = types.MustTypeFromPlan(args[j].Typ)
	}
	agg, err := aggexec.MakeGroupAgg(mp, expr.GetAggID(), false, nil, nil, typs...)
	if err != nil {
		return nil, err
	}
	defer agg.Free()
	if err = agg.GroupGrow(runs); err != nil {
		return nil, err
	}
	if err = agg.BatchFill(0, s.groups, s.args[i].Vec); err != nil {
		return nil, err
	}
	res, err := agg.Flush()
	if err != nil {
		return nil, err
	}
	if len(res) != 1 || res[0].Length() != runs {
		for _, vec := range res {
			vec.Free(mp)
		}
		return nil, moerr.NewInternalErrorNoCtx("unexpected aggregate result")
	}
	return res[0], nil
}

// findRuns numbers the runs of equal keys. It returns false if the keys are not
// in order.
func (s *groupHavingState) findRuns(key *vector.Vector) bool {
	switch key.GetType().Oid {
	case types.T_int8:
		return findKeyRuns[int8](s, key)
	case types.T_int16:
		return findKeyRuns[int16](s, key)
	case types.T_int32:
		return findKeyRuns[int32](s, key)
	case types.T_int64:
		return findKeyRuns[int64](s, key)
	case types.T_uint8:
		return findKeyRuns[uint8](s, key)
	case types.T_uint16:
		return findKeyRuns[uint16](s, key)
	case types.T_uint32:
		return findKeyRuns[uint32](s, key)
	case types.T_uint64:
		return findKeyRuns[uint64](s, key)
	}
	return false
}

func findKeyRuns[T int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64](s *groupHavingState, key *vector.Vector) bool {
	keys := vector.MustFixedColNoTypeCheck[T](key)
	if cap(s.groups) < len(keys) {
		s.groups = make([]uint64, len(keys))
	}
	s.groups = s.groups[:len(keys)]
	s.starts = append(s.starts[:0], 0)
	last := keys[0]
	for i, k := range keys {
		if k != last {
			if k < last {
				return false
			}
			last = k
			s.starts = append(s.starts, i)
		}
		s.groups[i] = uint64(len(s.starts))
	}
	return true
}

// resetGroupHaving ends one execution. The buffers stay for the next one.
func (tableScan *TableScan) resetGroupHaving() {
	s := &tableScan.ctr.having
	if s.tested > 0 && tableScan.OpAnalyzer != nil {
		stats := tableScan.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("ScanHavingTestedRows", s.tested)
		stats.AddExtraStat("ScanHavingDroppedRows", s.dropped)
	}
	for i := range s.args {
		s.args[i].ResetForNextQuery()
	}
	for _, executor := range s.having {
		executor.ResetForNextQuery()
	}
	s.off, s.skip, s.backoff, s.tested, s.dropped = false, 0, 0, 0, 0
}

func (s *groupHavingState) free() {
	for i := range s.args {
		s.args[i].Free()
	}
	for _, executor := range s.having {
		if executor != nil {
			executor.Free()
		}
	}
	s.args, s.having, s.input = nil, nil, nil
}
