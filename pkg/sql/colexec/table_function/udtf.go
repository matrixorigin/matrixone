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

package table_function

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// udtfState runs a callback table function, __mo_udtf (see
// docs/rfcs/20261214_user_defined_table_functions.md, section 4.3). Each
// input row starts an invocation: INITFUNC turns its arguments into a
// state, or the arguments are the state. Each NEXTFUNC call over the state
// says whether the invocation yields a row, the row, and the next state.
//
// The invocations of a batch of input rows run in lockstep: a round is one
// NEXTFUNC call over the states of every live invocation, so a vectorized
// callback is called once per round, not once per row. A single
// invocation, as a standalone call or a per-row start, is the case n = 1.
type udtfState struct {
	def plan.UdtfDefinition
	// out[i] is the definition column that output vector i carries.
	out []int

	init       []colexec.ExpressionExecutor
	initShared *colexec.SharedSubexpressions
	next       []colexec.ExpressionExecutor
	nextShared *colexec.SharedSubexpressions

	// in is the batch a callback reads: args or state. It borrows them.
	in *batch.Batch
	// args holds the argument rows of the invocations INITFUNC starts.
	// state holds one row per live invocation, and src[i] is the input row
	// that started invocation i. A round writes the state of the
	// invocations that go on into nextState and nextSrc, and the pairs
	// swap. The state owns all of them.
	args, state, nextState []*vector.Vector
	src, nextSrc           []int64
	// rows, sels and iota are scratch row lists; iota[i] = i.
	rows, sels, iota []int64
	// live is the scratch mask of the invocations that go on in a round.
	live bitmap.Bitmap
	// outSrc[i] is the input row of output row i.
	outSrc []int64
	// limited: a LIMIT pushed down to this source caps the rows; remaining
	// is how many it still lets through. No round starts past it.
	limited   bool
	remaining uint64
	// batch is the output; the state owns it.
	batch *batch.Batch
}

func udtfPrepare(proc *process.Process, tf *TableFunction) (tvfState, error) {
	s := &udtfState{in: batch.NewWithSize(0)}
	if err := s.prepare(proc, tf); err != nil {
		s.free(tf, proc, true, err)
		return nil, err
	}
	return s, nil
}

func (s *udtfState) prepare(proc *process.Process, tf *TableFunction) (err error) {
	def := &s.def
	if err = def.Unmarshal(tf.Params); err != nil {
		return err
	}
	n, k := len(def.StateTypes), len(def.Columns)
	if n == 0 || len(def.Nextfunc) != 1+k+n || (len(def.Initfunc) != 0 && len(def.Initfunc) != n) ||
		(len(def.Initfunc) == 0 && len(tf.Args) != n) {
		return moerr.NewInternalErrorf(proc.Ctx, "table function %s has an invalid definition", def.Name)
	}
	s.out = make([]int, len(tf.Attrs))
	for i, attr := range tf.Attrs {
		s.out[i] = -1
		for j, col := range def.Columns {
			if strings.EqualFold(attr, col) {
				s.out[i] = j
				break
			}
		}
		if s.out[i] < 0 {
			return moerr.NewInternalErrorf(proc.Ctx, "table function %s has no column %s", def.Name, attr)
		}
	}
	if tf.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tf.Args); err != nil {
		return err
	}
	tf.ctr.argVecs = make([]*vector.Vector, len(tf.Args))
	if len(def.Initfunc) != 0 {
		if s.init, s.initShared, err = udtfExecutors(proc, def.Initfunc); err != nil {
			return err
		}
	}
	if s.next, s.nextShared, err = udtfExecutors(proc, def.Nextfunc); err != nil {
		return err
	}
	mp := proc.Mp()
	s.args = make([]*vector.Vector, len(tf.Args))
	for i := range s.args {
		s.args[i] = vector.NewVec(types.MustTypeFromPlan(tf.Args[i].Typ), mp)
	}
	s.state = make([]*vector.Vector, n)
	s.nextState = make([]*vector.Vector, n)
	for i, t := range def.StateTypes {
		s.state[i] = vector.NewVec(types.MustTypeFromPlan(*t), mp)
		s.nextState[i] = vector.NewVec(types.MustTypeFromPlan(*t), mp)
	}
	return nil
}

// udtfExecutors builds the executors of a function's values: the values of
// one call share one evaluation.
func udtfExecutors(proc *process.Process, exprs []*plan.Expr) ([]colexec.ExpressionExecutor, *colexec.SharedSubexpressions, error) {
	picks := colexec.BindValuePicks(exprs...)
	executors, err := colexec.NewExpressionExecutorsSharingValues(proc, exprs, nil, picks)
	if err != nil {
		return nil, nil, err
	}
	slots := make([]*colexec.ExpressionExecutor, len(executors))
	for i := range executors {
		slots[i] = &executors[i]
	}
	return executors, colexec.ShareCommonSubexpressions(exprs, slots).WithValuePicks(picks), nil
}

// start begins the invocation of input row nthRow.
func (s *udtfState) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	s.src = s.src[:0]
	if nthRow == 0 {
		// The planner pushes a LIMIT only to a source call, which has one
		// input row; the cap is evaluated once per execution.
		s.limited = tf.Limit != nil
		if s.limited {
			limit, err := evalLimitExpression(proc, tf.Limit, 0)
			if err != nil {
				return err
			}
			s.remaining = limit
		}
	}
	if s.limited && s.remaining == 0 {
		// LIMIT 0, or the rows of earlier invocations used up the cap.
		return nil
	}
	s.rows = append(s.rows[:0], int64(nthRow))
	return s.startRows(tf, proc, s.rows)
}

// startAll starts an invocation for each of the n input rows.
func (s *udtfState) startAll(tf *TableFunction, proc *process.Process, n int) error {
	return s.startRows(tf, proc, s.identity(n))
}

// startRows starts an invocation for each of rows, input rows of the
// argument vectors.
func (s *udtfState) startRows(tf *TableFunction, proc *process.Process, rows []int64) error {
	s.src = s.src[:0]
	if s.init != nil && s.def.InitfuncStrict {
		// A strict INITFUNC yields no rows for a NULL argument.
		kept := s.sels[:0]
		for _, r := range rows {
			if !anyNullAt(tf.ctr.argVecs, r) {
				kept = append(kept, r)
			}
		}
		s.sels, rows = kept, kept
	}
	if len(rows) == 0 {
		return nil
	}
	mp := proc.Mp()
	if s.init == nil {
		// The arguments are the state.
		if err := gather(s.state, tf.ctr.argVecs, rows, mp); err != nil {
			return err
		}
	} else {
		if err := gather(s.args, tf.ctr.argVecs, rows, mp); err != nil {
			return err
		}
		s.in.Vecs = append(s.in.Vecs[:0], s.args...)
		s.in.SetRowCount(len(rows))
		s.initShared.NewBatch()
		all := s.identity(len(rows))
		for i, e := range s.init {
			v, err := e.Eval(proc, []*batch.Batch{s.in}, nil)
			if err != nil {
				return err
			}
			s.state[i].CleanOnlyData()
			if err = s.state[i].Union(v, all, mp); err != nil {
				return err
			}
		}
	}
	s.src = append(s.src, rows...)
	return nil
}

// gather sets each to[i] to the rows of from[i].
func gather(to, from []*vector.Vector, rows []int64, mp *mpool.MPool) error {
	for i, v := range from {
		to[i].CleanOnlyData()
		if err := to[i].Union(v, rows, mp); err != nil {
			return err
		}
	}
	return nil
}

func (s *udtfState) identity(n int) []int64 {
	for len(s.iota) < n {
		s.iota = append(s.iota, int64(len(s.iota)))
	}
	return s.iota[:n]
}

// call returns the next rows of the live invocations, up to a batch.
func (s *udtfState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	b, err := s.fill(tf, proc)
	if err != nil || b == nil {
		return vm.CancelResult, err
	}
	return vm.CallResult{Status: vm.ExecNext, Batch: b}, nil
}

// callBatch is call, with the input row of each output row.
func (s *udtfState) callBatch(tf *TableFunction, proc *process.Process) (*batch.Batch, []int64, error) {
	b, err := s.fill(tf, proc)
	return b, s.outSrc, err
}

// fill runs rounds until the output batch is full or every invocation has
// ended. It returns nil when no invocation yielded a row.
func (s *udtfState) fill(tf *TableFunction, proc *process.Process) (*batch.Batch, error) {
	if len(s.src) == 0 {
		return nil, nil
	}
	if s.batch == nil {
		s.batch = tf.createResultBatch(proc.Mp())
	} else {
		s.batch.CleanOnlyData()
	}
	s.outSrc = s.outSrc[:0]
	rows := 0
	// A round yields at most one row per live invocation: stop before one
	// could overflow the batch.
	for len(s.src) > 0 && (rows == 0 || rows+len(s.src) <= colexec.DefaultBatchSize) {
		if err := proc.Ctx.Err(); err != nil {
			return nil, err
		}
		n, err := s.round(proc)
		if err != nil {
			return nil, err
		}
		rows += n
	}
	if rows == 0 {
		return nil, nil
	}
	s.batch.SetRowCount(rows)
	return s.batch, nil
}

// round makes one NEXTFUNC call over the states of the live invocations.
// It appends the rows they yield to the output and keeps the invocations
// that go on, and returns the number of rows.
func (s *udtfState) round(proc *process.Process) (int, error) {
	if s.def.NextfuncStrict {
		// A strict NEXTFUNC ends an invocation whose state has a NULL.
		kept := s.sels[:0]
		for i := range s.src {
			if !anyNullAt(s.state, int64(i)) {
				kept = append(kept, int64(i))
			}
		}
		s.sels = kept
		if len(kept) < len(s.src) {
			if err := s.keep(proc, s.state, kept); err != nil {
				return 0, err
			}
		}
		if len(s.src) == 0 {
			return 0, nil
		}
	}
	mp := proc.Mp()
	s.in.Vecs = append(s.in.Vecs[:0], s.state...)
	s.in.SetRowCount(len(s.src))
	s.nextShared.NewBatch()
	inputs := []*batch.Batch{s.in}
	more, err := s.next[0].Eval(proc, inputs, nil)
	if err != nil {
		return 0, err
	}
	// The invocations whose `more` is TRUE yield a row and go on.
	kept := s.sels[:0]
	switch {
	case more.IsConstNull():
	case more.IsConst():
		if vector.GetFixedAtNoTypeCheck[bool](more, 0) {
			kept = append(kept, s.identity(len(s.src))...)
		}
	default:
		values := vector.MustFixedColNoTypeCheck[bool](more)
		if nulls := more.GetNulls(); nulls.Any() {
			for i := range s.src {
				if values[i] && !nulls.Contains(uint64(i)) {
					kept = append(kept, int64(i))
				}
			}
		} else {
			for i := range s.src {
				if values[i] {
					kept = append(kept, int64(i))
				}
			}
		}
	}
	s.sels = kept
	if s.limited && uint64(len(kept)) > s.remaining {
		kept = kept[:s.remaining]
	}
	if len(kept) == 0 {
		s.src = s.src[:0]
		return 0, nil
	}
	if len(kept) < len(s.src) {
		// An invocation whose `more` is not TRUE ends: its row and next
		// state are not evaluated, so neither can fail. Compact the state to
		// the invocations that go on; the values of a multi-value NEXTFUNC
		// they share are kept, not evaluated again.
		if err = s.live.InitWithRows(int64(len(s.src)), kept, mp); err != nil {
			return 0, err
		}
		if err = s.nextShared.Compact(&s.live); err != nil {
			return 0, err
		}
		if err = s.keep(proc, s.state, kept); err != nil {
			return 0, err
		}
		kept = s.identity(len(s.src))
		s.in.Vecs = append(s.in.Vecs[:0], s.state...)
		s.in.SetRowCount(len(s.src))
	}
	for i, col := range s.out {
		v, err := s.next[1+col].Eval(proc, inputs, nil)
		if err != nil {
			return 0, err
		}
		if err = s.batch.Vecs[i].Union(v, kept, mp); err != nil {
			return 0, err
		}
	}
	for _, r := range kept {
		s.outSrc = append(s.outSrc, s.src[r])
	}
	k := len(s.def.Columns)
	for i := range s.nextState {
		v, err := s.next[1+k+i].Eval(proc, inputs, nil)
		if err != nil {
			return 0, err
		}
		s.nextState[i].CleanOnlyData()
		if err = s.nextState[i].Union(v, kept, mp); err != nil {
			return 0, err
		}
	}
	s.advance(kept)
	if s.limited {
		s.remaining -= uint64(len(kept))
		if s.remaining == 0 {
			s.src = s.src[:0]
		}
	}
	return len(kept), nil
}

// keep keeps the invocations at rows of the state, from.
func (s *udtfState) keep(proc *process.Process, from []*vector.Vector, rows []int64) error {
	if err := gather(s.nextState, from, rows, proc.Mp()); err != nil {
		return err
	}
	s.advance(rows)
	return nil
}

// advance makes nextState the state of the invocations at rows.
func (s *udtfState) advance(rows []int64) {
	s.nextSrc = s.nextSrc[:0]
	for _, r := range rows {
		s.nextSrc = append(s.nextSrc, s.src[r])
	}
	s.state, s.nextState = s.nextState, s.state
	s.src, s.nextSrc = s.nextSrc, s.src
}

func anyNullAt(vecs []*vector.Vector, row int64) bool {
	for _, v := range vecs {
		if v.IsNull(uint64(row)) {
			return true
		}
	}
	return false
}

func (s *udtfState) end(tf *TableFunction, proc *process.Process) error {
	return nil
}

func (s *udtfState) reset(tf *TableFunction, proc *process.Process) {
	s.src, s.limited = s.src[:0], false
	for _, e := range s.init {
		e.ResetForNextQuery()
	}
	for _, e := range s.next {
		e.ResetForNextQuery()
	}
	s.initShared.ResetForNextQuery()
	s.nextShared.ResetForNextQuery()
	s.live.Free()
	for _, vecs := range [][]*vector.Vector{s.args, s.state, s.nextState} {
		for _, v := range vecs {
			v.CleanOnlyData()
		}
	}
	if s.batch != nil {
		s.batch.CleanOnlyData()
	}
}

func (s *udtfState) free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error) {
	for _, exprs := range [][]colexec.ExpressionExecutor{s.init, s.next} {
		for _, e := range exprs {
			if e != nil {
				e.Free()
			}
		}
	}
	s.init, s.next, s.initShared, s.nextShared = nil, nil, nil, nil
	mp := proc.Mp()
	for _, vecs := range [][]*vector.Vector{s.args, s.state, s.nextState} {
		for _, v := range vecs {
			if v != nil {
				v.Free(mp)
			}
		}
	}
	s.args, s.state, s.nextState = nil, nil, nil
	s.live.Free()
	s.in.Vecs = nil
	if s.batch != nil {
		s.batch.Clean(mp)
		s.batch = nil
	}
}

const udtfFunctionName = plan.UdtfFunctionName
