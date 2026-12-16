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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
type udtfState struct {
	def plan.UdtfDefinition
	// out[i] is the definition column that output vector i carries.
	out []int

	init       []colexec.ExpressionExecutor
	initShared *colexec.SharedSubexpressions
	next       []colexec.ExpressionExecutor
	nextShared *colexec.SharedSubexpressions

	// in is the one-row batch a call reads: args or state. It borrows them.
	in *batch.Batch
	// args, state and nextState hold one row each; the state owns them.
	// nextState receives NEXTFUNC's new state, and then the two swap.
	args, state, nextState []*vector.Vector
	// live: the invocation has not ended.
	live bool
	// limited: a LIMIT pushed down to this source caps the rows; remaining
	// is how many it still lets through. NEXTFUNC is not called past it.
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
	s.live = false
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
	mp := proc.Mp()
	for i, v := range tf.ctr.argVecs {
		s.args[i].CleanOnlyData()
		if err := s.args[i].UnionOne(v, int64(nthRow), mp); err != nil {
			return err
		}
	}
	if s.init == nil {
		for i := range s.state {
			s.state[i].CleanOnlyData()
			if err := s.state[i].UnionOne(s.args[i], 0, mp); err != nil {
				return err
			}
		}
		s.live = true
		return nil
	}
	if s.def.InitfuncStrict && anyNullRow(s.args) {
		// A strict INITFUNC yields no rows for a NULL argument.
		return nil
	}
	if err := s.eval(proc, s.init, s.initShared, s.args, s.state); err != nil {
		return err
	}
	s.live = true
	return nil
}

// eval evaluates exprs over the one row of from into to, which it clears.
func (s *udtfState) eval(proc *process.Process, exprs []colexec.ExpressionExecutor, shared *colexec.SharedSubexpressions,
	from, to []*vector.Vector) error {
	s.in.Vecs = append(s.in.Vecs[:0], from...)
	s.in.SetRowCount(1)
	shared.NewBatch()
	for i, e := range exprs {
		v, err := e.Eval(proc, []*batch.Batch{s.in}, nil)
		if err != nil {
			return err
		}
		to[i].CleanOnlyData()
		if err = to[i].UnionOne(v, 0, proc.Mp()); err != nil {
			return err
		}
	}
	return nil
}

// call returns the invocation's next rows, up to a batch.
func (s *udtfState) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	if !s.live {
		return vm.CancelResult, nil
	}
	if s.batch == nil {
		s.batch = tf.createResultBatch(proc.Mp())
	} else {
		s.batch.CleanOnlyData()
	}
	budget := colexec.DefaultBatchSize
	if s.limited && s.remaining < uint64(budget) {
		budget = int(s.remaining)
	}
	k := len(s.def.Columns)
	rows := 0
	for rows < budget {
		if err := proc.Ctx.Err(); err != nil {
			return vm.CancelResult, err
		}
		more, err := s.step(proc, k)
		if err != nil {
			return vm.CancelResult, err
		}
		if !more {
			s.live = false
			break
		}
		rows++
	}
	if s.limited {
		s.remaining -= uint64(rows)
		if s.remaining == 0 {
			s.live = false
		}
	}
	if rows == 0 {
		return vm.CancelResult, nil
	}
	s.batch.SetRowCount(rows)
	return vm.CallResult{Status: vm.ExecNext, Batch: s.batch}, nil
}

// step makes one NEXTFUNC call. When it yields a row, step appends the row
// to the output and advances the state.
func (s *udtfState) step(proc *process.Process, k int) (bool, error) {
	if s.def.NextfuncStrict && anyNullRow(s.state) {
		// A strict NEXTFUNC ends an invocation whose state has a NULL.
		return false, nil
	}
	mp := proc.Mp()
	s.in.Vecs = append(s.in.Vecs[:0], s.state...)
	s.in.SetRowCount(1)
	s.nextShared.NewBatch()
	inputs := []*batch.Batch{s.in}
	more, err := s.next[0].Eval(proc, inputs, nil)
	if err != nil {
		return false, err
	}
	if more.IsNull(0) || !vector.GetFixedAtNoTypeCheck[bool](more, 0) {
		return false, nil
	}
	for i, col := range s.out {
		v, err := s.next[1+col].Eval(proc, inputs, nil)
		if err != nil {
			return false, err
		}
		if err = s.batch.Vecs[i].UnionOne(v, 0, mp); err != nil {
			return false, err
		}
	}
	for i := range s.nextState {
		v, err := s.next[1+k+i].Eval(proc, inputs, nil)
		if err != nil {
			return false, err
		}
		s.nextState[i].CleanOnlyData()
		if err = s.nextState[i].UnionOne(v, 0, mp); err != nil {
			return false, err
		}
	}
	s.state, s.nextState = s.nextState, s.state
	return true, nil
}

func anyNullRow(vecs []*vector.Vector) bool {
	for _, v := range vecs {
		if v.IsNull(0) {
			return true
		}
	}
	return false
}

func (s *udtfState) end(tf *TableFunction, proc *process.Process) error {
	return nil
}

func (s *udtfState) reset(tf *TableFunction, proc *process.Process) {
	s.live, s.limited = false, false
	for _, e := range s.init {
		e.ResetForNextQuery()
	}
	for _, e := range s.next {
		e.ResetForNextQuery()
	}
	s.initShared.ResetForNextQuery()
	s.nextShared.ResetForNextQuery()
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
	s.in.Vecs = nil
	if s.batch != nil {
		s.batch.Clean(mp)
		s.batch = nil
	}
}

const udtfFunctionName = plan.UdtfFunctionName
