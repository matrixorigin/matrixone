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
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GroupHaving describes the aggregation directly above a scan that groups by
// the leading primary key column. The scan uses it to drop the rows of a group
// that is complete in one block and fails HAVING; all other rows go up
// unchanged. It is read-only and shared by the parallel scans.
type GroupHaving struct {
	Key    int            // column of the scan to group by
	Aggs   []RunAggregate // all aggregates, over the scan's columns
	Having []*plan.Expr   // over the group key, then the aggregates
}

const (
	// The step stays on while it drops at least three quarters of the rows.
	// It costs 0.1 to 0.7 of what the aggregation costs per row, the most with
	// one row per group, close keys and SUM.
	groupHavingMinDropQuarters = 3
	// It starts with a trial of this many rows.
	groupHavingTrialRows = 1024
	// After a trial or a batch that drops too little, the scan passes this many
	// batches without a look, then twice as many, and so on.
	groupHavingFirstPause = 16
	groupHavingMaxPause   = 256
)

type groupHavingState struct {
	having  []colexec.ExpressionExecutor
	starts  []int        // first row of each run
	pass    []bool       // per run
	rows    []int64      // rows to keep
	input   *batch.Batch // one row per run: the key, then the aggregates
	off     bool         // failed once: leave the error, if it is one, to the aggregation
	active  bool         // the last trial or batch dropped enough
	skip    int          // batches to pass without a look
	pause   int          // length of the last pause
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
	if !s.active {
		inner, dropped, err := tableScan.selectGroupHaving(proc, bat, min(count, groupHavingTrialRows))
		if err != nil {
			s.giveUp(proc)
			return nil
		}
		// Without a complete group in the trial only the batch can tell.
		if inner > 0 && tooFewDropped(dropped, inner) {
			s.rest()
			return nil
		}
	}
	_, dropped, err := tableScan.selectGroupHaving(proc, bat, count)
	if err != nil {
		s.giveUp(proc)
		return nil
	}
	s.dropped += int64(dropped)
	if tooFewDropped(dropped, count) {
		s.rest()
	} else {
		s.active, s.pause = true, 0
	}
	if dropped == 0 {
		return nil
	}
	return shrinkPopulatedVecs(bat, s.rows, tableScan.mp(proc))
}

func tooFewDropped(dropped, rows int) bool {
	return 4*dropped < groupHavingMinDropQuarters*rows
}

// giveUp ends the step after an error. The aggregation may never compute this
// group, for example under a LIMIT. If it does, it meets the same error.
func (s *groupHavingState) giveUp(proc *process.Process) {
	s.off = true
	s.free(proc)
}

func (s *groupHavingState) rest() {
	s.active = false
	s.pause = min(max(2*s.pause, groupHavingFirstPause), groupHavingMaxPause)
	s.skip = s.pause
}

// selectGroupHaving looks at the first count rows of the batch. It returns how
// many of them belong to groups that are complete in these rows, and how many
// of those fail HAVING; s.rows lists all others. The groups of the first and
// the last row may continue elsewhere, so they always stay.
func (tableScan *TableScan) selectGroupHaving(proc *process.Process, bat *batch.Batch, count int) (inner, dropped int, err error) {
	s, spec := &tableScan.ctr.having, tableScan.GroupHaving
	key := bat.Vecs[spec.Key]
	if count < 3 || key.IsConst() || key.IsDict() || key.Length() != bat.RowCount() || key.GetNulls().Any() || !s.findRuns(key, count) {
		return 0, 0, nil
	}
	s.tested += int64(count)
	runs := len(s.starts)
	if runs < 3 {
		return 0, 0, nil
	}
	if s.having == nil {
		if err = s.prepare(proc, spec, *key.GetType()); err != nil {
			return 0, 0, err
		}
	}
	ok, err := s.evaluate(proc, spec, bat, count)
	if !ok || err != nil {
		return 0, 0, err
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
	return s.starts[runs-1] - s.starts[1], count - len(s.rows), nil
}

func (s *groupHavingState) prepare(proc *process.Process, spec *GroupHaving, keyType types.Type) (err error) {
	s.input = batch.NewWithSize(1 + len(spec.Aggs))
	s.input.Vecs[0] = vector.NewVec(keyType, proc.Mp())
	for i, agg := range spec.Aggs {
		if agg.Op != RunUnused {
			s.input.Vecs[1+i] = vector.NewVec(agg.Result, proc.Mp())
		}
	}
	s.having, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, spec.Having)
	return err
}

// evaluate sets s.pass for every run. HAVING runs with the executors that the
// filter above the aggregation uses. It returns false if an aggregate cannot
// be computed for this batch.
func (s *groupHavingState) evaluate(proc *process.Process, spec *GroupHaving, bat *batch.Batch, count int) (bool, error) {
	runs := len(s.starts)
	for _, vec := range s.input.Vecs {
		if vec != nil && vec.Length() < runs {
			if err := vec.PreExtend(runs-vec.Length(), proc.Mp()); err != nil {
				return false, err
			}
		}
		if vec != nil {
			vec.SetLength(runs)
		}
	}
	s.fillKeys(bat.Vecs[spec.Key])
	for i, agg := range spec.Aggs {
		var arg *vector.Vector
		if agg.Column >= 0 {
			arg = bat.Vecs[agg.Column]
		}
		if !agg.fill(s.input.Vecs[1+i], arg, s.starts, count) {
			return false, nil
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
			return false, err
		}
		if !vec.GetType().IsBoolean() {
			return false, moerr.NewInvalidInput(proc.Ctx, "filter condition is not boolean")
		}
		if vec.IsConst() {
			if vec.IsConstNull() || !vector.GetFixedAtNoTypeCheck[bool](vec, 0) {
				clear(s.pass)
			}
			continue
		}
		for run, ok := range vector.MustFixedColNoTypeCheck[bool](vec)[:runs] {
			s.pass[run] = s.pass[run] && ok
		}
		if nulls := vec.GetNulls(); nulls.Any() {
			for run := range s.pass {
				s.pass[run] = s.pass[run] && !nulls.Contains(uint64(run))
			}
		}
	}
	return true, nil
}

// runKey covers the values of the key and of the aggregates' arguments.
type runKey interface {
	int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64
}

// findRuns finds the runs of equal keys in the first count rows. It returns
// false if the keys are not in order.
func (s *groupHavingState) findRuns(key *vector.Vector, count int) bool {
	switch key.GetType().Oid {
	case types.T_int8:
		return findKeyRuns[int8](s, key, count)
	case types.T_int16:
		return findKeyRuns[int16](s, key, count)
	case types.T_int32:
		return findKeyRuns[int32](s, key, count)
	case types.T_int64:
		return findKeyRuns[int64](s, key, count)
	case types.T_uint8:
		return findKeyRuns[uint8](s, key, count)
	case types.T_uint16:
		return findKeyRuns[uint16](s, key, count)
	case types.T_uint32:
		return findKeyRuns[uint32](s, key, count)
	case types.T_uint64:
		return findKeyRuns[uint64](s, key, count)
	}
	return false
}

func findKeyRuns[T runKey](s *groupHavingState, key *vector.Vector, count int) bool {
	keys := vector.MustFixedColNoTypeCheck[T](key)[:count]
	if cap(s.starts) < count {
		s.starts = make([]int, count)
	}
	starts := s.starts[:count]
	starts[0] = 0
	runs, last := 1, keys[0]
	for i, k := range keys {
		if k != last {
			if k < last {
				return false
			}
			last = k
			starts[runs] = i
			runs++
		}
	}
	s.starts = starts[:runs]
	return true
}

// fillKeys sets the key of every run.
func (s *groupHavingState) fillKeys(key *vector.Vector) {
	switch key.GetType().Oid.FixedLength() {
	case 1:
		copyRunKeys[uint8](s, key)
	case 2:
		copyRunKeys[uint16](s, key)
	case 4:
		copyRunKeys[uint32](s, key)
	case 8:
		copyRunKeys[uint64](s, key)
	}
}

func copyRunKeys[T runKey](s *groupHavingState, key *vector.Vector) {
	keys, out := vector.MustFixedColNoTypeCheck[T](key), vector.MustFixedColNoTypeCheck[T](s.input.Vecs[0])
	for run, start := range s.starts {
		out[run] = keys[start]
	}
}

// resetGroupHaving ends one execution. The buffers stay for the next one.
func (tableScan *TableScan) resetGroupHaving() {
	s := &tableScan.ctr.having
	if s.tested > 0 && tableScan.OpAnalyzer != nil {
		stats := tableScan.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("ScanHavingTestedRows", s.tested)
		stats.AddExtraStat("ScanHavingDroppedRows", s.dropped)
	}
	for _, executor := range s.having {
		executor.ResetForNextQuery()
	}
	s.off, s.active, s.skip, s.pause, s.tested, s.dropped = false, false, 0, 0, 0, 0
}

func (s *groupHavingState) free(proc *process.Process) {
	if s.input != nil {
		s.input.Clean(proc.Mp())
	}
	for _, executor := range s.having {
		if executor != nil {
			executor.Free()
		}
	}
	s.having, s.input = nil, nil
}
