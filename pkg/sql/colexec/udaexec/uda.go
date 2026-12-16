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

// Package udaexec runs user-defined aggregates (CREATE AGGREGATE). The plan
// carries an aggregate's definition, plan.UdaDefinition, as the
// configuration of __mo_uda; a Program evaluates its functions in an
// operator's process and gives the executor an ordinary AggregateDef.
package udaexec

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Program runs one user-defined aggregate of an operator: it holds the
// executors of the aggregate's functions, built in the operator's process.
// Every executor the operator makes of the aggregate shares it, and calls it
// one at a time.
//
// A group's state is its N state columns, held NULL-initialized, and a
// BOOL column that is NULL while the group is untouched: no row or partial
// state has reached it, and its state is the INITCOND. Varlena state
// columns come first, so that the executor reserves their growth.
type Program struct {
	proc *process.Process
	mp   *mpool.MPool
	name string
	// With the call's ORDER BY: its first argCount arguments are the
	// aggregate's, and order sorts each group's rows.
	argCount int
	order    []aggexec.OrderKey

	state  []types.Type
	result types.Type
	// phys[i] is the column of state column i; flag is the touched column.
	phys []int
	flag int
	// varlena: some state column is varlena.
	varlena bool
	// init holds the INITCOND of each state column, one row.
	init []*vector.Vector
	// firstIsState: SFUNC is strict and the state starts NULL, so a group's
	// first row's argument becomes its state (PostgreSQL's rule).
	firstIsState  bool
	sfuncStrict   bool
	combineStrict bool

	sfunc, combine []colexec.ExpressionExecutor
	final          colexec.ExpressionExecutor
	sfuncShared    *colexec.SharedSubexpressions
	combineShared  *colexec.SharedSubexpressions

	// moving is the moving-aggregate program, nil without one. Of a moving
	// program, inv is MINVFUNC, which takes a row out of the state.
	moving    *Program
	inv       []colexec.ExpressionExecutor
	invShared *colexec.SharedSubexpressions
	invStrict bool

	// pending are the new states of a call, by group, which apply writes
	// into the executor's state; key identifies the call they are for.
	pending   stateSet
	pendingAt map[uint64]int
	pendingGs []uint64
	key       callKey

	// Scratch, reused across calls.
	in       *batch.Batch
	cur      stateSet
	part     stateSet
	tmp      stateSet
	next     stateSet
	out      stateSet
	inputs   []*vector.Vector
	argCols  []*vector.Vector
	initCols []*vector.Vector
	items    []item
	round    []item
	starts   []int
	ordered  []uint64
	logical  []int
	occ      []int32
	counts   map[uint64]int32
	sels     []int64
	idx      []int
	gs       []uint64
	foldGs   []uint64
	nextGs   []uint64
	pairs    []pair
	calls    []int
	trueVec  *vector.Vector
}

// item is a row, or a partial state, and the zero-based group it goes to.
type item struct {
	row int64
	g   uint64
}

// pair is a combine of left row l with right row r: by a call (call is the
// row of its result), or by taking one side.
type pair struct {
	l, r int
	call int
	take int8 // 0: call, 1: left, 2: right
}

// callKey identifies a Step or Combine call, so that the one after its
// reservation applies the states it computed.
type callKey struct {
	dst, src *aggexec.States
	offset   int
	groups   *uint64
	n        int
}

// stateSet is a column of states: N vectors and whether each is touched.
type stateSet struct {
	vecs    []*vector.Vector
	touched []bool
	// compactAt[i] is the area size of vecs[i] past which compact counts
	// its live bytes.
	compactAt []int
}

// New builds the program of the aggregate call whose configuration is
// config, the encoded plan.UdaConfig, in proc. Its executors allocate from
// mp, or from the process's pool when mp is nil.
func New(proc *process.Process, config []byte, mp *mpool.MPool) (p *Program, err error) {
	var call plan.UdaConfig
	if err = call.Unmarshal(config); err != nil {
		return nil, err
	}
	var def plan.UdaDefinition
	if err = def.Unmarshal(call.Definition); err != nil {
		return nil, err
	}
	var order []aggexec.OrderKey
	for _, k := range call.Order {
		key, err := aggexec.MakeOrderKey(int(k.ArgIndex), k.Flag)
		if err != nil {
			return nil, err
		}
		order = append(order, key)
	}
	if def.Moving != nil && (len(def.Moving.Invfunc) != len(def.Moving.StateTypes) ||
		len(def.Moving.Combinefunc) != 0 || def.Moving.Moving != nil) {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid moving definition", def.Name)
	}
	if p, err = newProgram(proc, &def, mp); err != nil {
		return nil, err
	}
	p.argCount, p.order = int(call.ArgCount), order
	return p, nil
}

// newProgram builds the program of def.
func newProgram(proc *process.Process, def *plan.UdaDefinition, mp *mpool.MPool) (p *Program, err error) {
	n := len(def.StateTypes)
	if n == 0 || len(def.Sfunc) != n ||
		(len(def.Combinefunc) != 0 && len(def.Combinefunc) != n) ||
		(len(def.Initcond) != 0 && len(def.Initcond) != n) {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid definition", def.Name)
	}
	if mp == nil {
		mp = proc.Mp()
	}
	p = &Program{
		proc:          proc,
		mp:            mp,
		name:          def.Name,
		state:         make([]types.Type, n),
		phys:          make([]int, n),
		flag:          n,
		sfuncStrict:   def.SfuncStrict,
		combineStrict: def.CombinefuncStrict,
		invStrict:     def.InvfuncStrict,
		pendingAt:     make(map[uint64]int),
		counts:        make(map[uint64]int32),
		in:            batch.NewWithSize(0),
	}
	defer func() {
		if err != nil {
			p.Free()
		}
	}()
	col := 0
	for i, t := range def.StateTypes {
		p.state[i] = types.MustTypeFromPlan(*t)
		if p.state[i].IsVarlen() {
			p.phys[i], p.varlena = col, true
			col++
		}
	}
	for i := range p.state {
		if !p.state[i].IsVarlen() {
			p.phys[i] = col
			col++
		}
	}
	p.logical = make([]int, len(p.state)+1)
	for i, c := range p.phys {
		p.logical[c] = i
	}
	if err = p.makeInit(def.Initcond); err != nil {
		return nil, err
	}
	initNull := false
	for _, v := range p.init {
		initNull = initNull || v.IsNull(0)
	}
	// CREATE AGGREGATE allows this only for one state column of the type
	// of the one argument.
	p.firstIsState = p.sfuncStrict && initNull
	if p.sfunc, p.sfuncShared, err = p.executors(def.Sfunc); err != nil {
		return nil, err
	}
	if len(def.Combinefunc) != 0 {
		if p.combine, p.combineShared, err = p.executors(def.Combinefunc); err != nil {
			return nil, err
		}
	}
	if len(def.Invfunc) != 0 {
		if p.inv, p.invShared, err = p.executors(def.Invfunc); err != nil {
			return nil, err
		}
	}
	if def.Moving != nil {
		if p.moving, err = newProgram(proc, def.Moving, mp); err != nil {
			return nil, err
		}
	}
	if def.Finalfunc != nil {
		p.result = types.MustTypeFromPlan(def.Finalfunc.Typ)
		if p.final, err = colexec.NewExpressionExecutorWithAllocation(proc, def.Finalfunc, p.allocation()); err != nil {
			return nil, err
		}
	} else {
		p.result = p.state[0]
	}
	p.trueVec = vector.NewVec(types.T_bool.ToType(), mp)
	if err = vector.AppendFixed(p.trueVec, true, false, mp); err != nil {
		return nil, err
	}
	for _, s := range []*stateSet{&p.pending, &p.cur, &p.part, &p.tmp, &p.next, &p.out} {
		s.vecs = make([]*vector.Vector, n)
		for i := range s.vecs {
			s.vecs[i] = vector.NewVec(p.state[i], mp)
		}
	}
	p.initCols = make([]*vector.Vector, n)
	for i := range p.initCols {
		p.initCols[i] = vector.NewVec(p.state[i], mp)
	}
	return p, nil
}

// allocation is the pool the executors' results take, nil for the
// process's.
func (p *Program) allocation() *mpool.MPool {
	if p.mp == p.proc.Mp() {
		return nil
	}
	return p.mp
}

func (p *Program) makeInit(initcond []*plan.Expr) error {
	p.init = make([]*vector.Vector, len(p.state))
	for i, t := range p.state {
		p.init[i] = vector.NewVec(t, p.mp)
		if len(initcond) == 0 {
			if err := vector.AppendAny(p.init[i], nil, true, p.mp); err != nil {
				return err
			}
			continue
		}
		v, free, err := colexec.GetReadonlyResultFromNoColumnExpression(p.proc, initcond[i])
		if err != nil {
			return err
		}
		err = p.init[i].UnionOne(v, 0, p.mp)
		free()
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *Program) executors(exprs []*plan.Expr) ([]colexec.ExpressionExecutor, *colexec.SharedSubexpressions, error) {
	// A function of several values runs once for all of them: its value
	// picks share one evaluation.
	picks := colexec.BindValuePicks(exprs...)
	executors, err := colexec.NewExpressionExecutorsSharingValues(p.proc, exprs, p.allocation(), picks)
	if err != nil {
		return nil, nil, err
	}
	slots := make([]*colexec.ExpressionExecutor, len(executors))
	for i := range executors {
		slots[i] = &executors[i]
	}
	return executors, colexec.ShareCommonSubexpressions(exprs, slots).WithValuePicks(picks), nil
}

// Reset readies the program for another execution of its operator, in
// proc.
func (p *Program) Reset(proc *process.Process) {
	p.proc = proc
	for _, e := range p.sfunc {
		e.ResetForNextQuery()
	}
	for _, e := range p.combine {
		e.ResetForNextQuery()
	}
	for _, e := range p.inv {
		e.ResetForNextQuery()
	}
	if p.final != nil {
		p.final.ResetForNextQuery()
	}
	p.sfuncShared.ResetForNextQuery()
	p.combineShared.ResetForNextQuery()
	p.invShared.ResetForNextQuery()
	p.clearPending()
	if p.moving != nil {
		p.moving.Reset(proc)
	}
}

// Free frees the program's executors and vectors.
func (p *Program) Free() {
	for _, e := range p.sfunc {
		if e != nil {
			e.Free()
		}
	}
	for _, e := range p.combine {
		if e != nil {
			e.Free()
		}
	}
	for _, e := range p.inv {
		if e != nil {
			e.Free()
		}
	}
	if p.final != nil {
		p.final.Free()
	}
	p.sfunc, p.combine, p.inv, p.final = nil, nil, nil, nil
	if p.moving != nil {
		p.moving.Free()
		p.moving = nil
	}
	for _, s := range []*stateSet{&p.pending, &p.cur, &p.part, &p.tmp, &p.next, &p.out} {
		s.free(p.mp)
	}
	for _, vs := range [][]*vector.Vector{p.init, p.initCols, p.inputs[:cap(p.inputs)], p.argCols[:cap(p.argCols)]} {
		for _, v := range vs {
			if v != nil {
				v.Free(p.mp)
			}
		}
	}
	p.init, p.initCols, p.inputs, p.argCols = nil, nil, nil, nil
	if p.trueVec != nil {
		p.trueVec.Free(p.mp)
		p.trueVec = nil
	}
}

// Definition is the aggregate's AggregateDef for its argument types, an
// AggregateFactory.
func (p *Program) Definition(args []types.Type) (*aggexec.AggregateDef, error) {
	if len(p.order) == 0 {
		return p.definition(args), nil
	}
	if p.argCount > len(args) {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid ORDER BY", p.name)
	}
	return aggexec.OrderedDef(p.definition(args[:p.argCount]), args, p.order)
}

// HasMoving reports whether the call has a moving definition, which
// MovingDefinition makes: the aggregate has one, and the call no ORDER BY.
func (p *Program) HasMoving() bool { return p.moving != nil && len(p.order) == 0 }

// MovingDefinition is the AggregateDef of the aggregate's moving definition
// for its argument types, an AggregateFactory: a window whose frame start
// moves slides it, adding each row that enters the frame and taking out
// with MINVFUNC each that leaves. Its Combine only copies a state into an
// untouched group, as the window copies its frame's state to the output
// row's.
func (p *Program) MovingDefinition(args []types.Type) (*aggexec.AggregateDef, error) {
	m := p.moving
	def := m.definition(args)
	rows := def.Runtime.(*rowBuffer)
	def.Combine = func(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
		if err := rows.Sync(dst); err != nil {
			return err
		}
		if m.key != mergeKey(dst, src, offset, groups) {
			if err := m.computeCopy(dst, groups, src, offset); err != nil {
				m.clearPending()
				return err
			}
		}
		return m.apply(dst)
	}
	if m.varlena {
		def.ReserveMerge = func(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
			if err := m.computeCopy(dst, groups, src, offset); err != nil {
				m.clearPending()
				return err
			}
			return m.reserve(dst, mergeKey(dst, src, offset, groups))
		}
	}
	def.Kernels.SlidingAdd = m.slidingAdd
	def.Kernels.SlidingRemove = m.slidingRemove
	return def, nil
}

// definition is the aggregate's AggregateDef for its argument types.
func (p *Program) definition(args []types.Type) *aggexec.AggregateDef {
	cols := make([]aggexec.StateColumn, len(p.state)+1)
	for i, t := range p.state {
		cols[p.phys[i]] = aggexec.StateColumn{Type: t, Init: aggexec.InitNull}
	}
	cols[p.flag] = aggexec.StateColumn{Type: types.T_bool.ToType(), Init: aggexec.InitNull}
	rows := &rowBuffer{p: p}
	def := &aggexec.AggregateDef{
		Name:   p.name,
		Args:   args,
		Result: p.result,
		State:  cols,
		Step:   rows.step,
		Final:  p.finalize,
		// The configuration is the definition, which made the program.
		Configure: func([]byte) error { return nil },
		Runtime:   rows,
	}
	if p.combine != nil {
		// The executor's rows reach its groups before what merges into them.
		def.Combine = func(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
			if err := rows.Sync(dst); err != nil {
				return err
			}
			return p.merge(dst, groups, src, offset)
		}
	}
	if p.varlena {
		def.Props.VarlenaGrowth = aggexec.GrowthReserved
		def.ReserveFill = p.reserveFill
		def.ReserveMerge = p.reserveMerge
	}
	return def
}

// bufferRows is how many rows an executor's Step keeps before it evaluates
// them: an evaluation costs mostly per call (one Python RPC, say), and the
// group operator steps 256 rows at a time.
const bufferRows = 8192

// rowBuffer is an executor's runtime: the rows its Step keeps until it has
// bufferRows of them, or the executor reads its groups (Sync). The kept
// arguments take the program's pool, as the arguments' evaluation does.
// Under an allocation account, varlena state is not buffered: its growth is
// reserved before each Step (GrowthReserved), which then applies its rows.
type rowBuffer struct {
	p        *Program
	groups   []uint64
	args     []*vector.Vector
	reserved bool
}

func (b *rowBuffer) step(s *aggexec.States, offset int, groups []uint64, args []*vector.Vector) error {
	if b.reserved {
		return b.p.step(s, offset, groups, args)
	}
	for len(b.args) < len(args) {
		b.args = append(b.args, vector.NewVec(*args[len(b.args)].GetType(), b.p.mp))
	}
	for i, a := range args {
		if err := b.args[i].UnionBatch(a, int64(offset), len(groups), nil, b.p.mp); err != nil {
			return err
		}
	}
	b.groups = append(b.groups, groups...)
	if len(b.groups) < bufferRows {
		return nil
	}
	return b.Sync(s)
}

// SetAllocationAccount is called before the executor's first Step: the
// account outlives the executor.
func (b *rowBuffer) SetAllocationAccount(allocation *aggexec.AllocationAccount) error {
	b.reserved = allocation != nil && b.p.varlena
	return nil
}

func (b *rowBuffer) ClearAllocationAccount() { b.reserved = false }

// Sync takes the kept rows into their groups.
func (b *rowBuffer) Sync(s *aggexec.States) error {
	if len(b.groups) == 0 {
		return nil
	}
	err := b.p.step(s, 0, b.groups, b.args)
	b.groups = b.groups[:0]
	for _, v := range b.args {
		v.CleanOnlyData()
	}
	return err
}

func (b *rowBuffer) Size() int64 {
	var n int64
	for _, v := range b.args {
		n += int64(v.Allocated())
	}
	return n + int64(cap(b.groups))*8
}

func (b *rowBuffer) Free() {
	for _, v := range b.args {
		v.Free(b.p.mp)
	}
	b.args, b.groups = nil, nil
}

func (s *stateSet) reset() {
	for _, v := range s.vecs {
		v.CleanOnlyData()
	}
	s.touched = s.touched[:0]
	s.compactAt = s.compactAt[:0]
}

// compactSlack is how many stale bytes a varlena column of a state set
// keeps before compact copies its live bytes.
const compactSlack = 1 << 20

// compact copies a varlena column whose stale bytes exceed its live bytes
// by compactSlack: a state set rewritten in place (the pending states of a
// group that takes several rows one at a time) appends each new value to
// the column's area. It counts the live bytes only once the area passes
// 2*live+slack, so a count follows at least slack bytes of growth.
func (s *stateSet) compact(mp *mpool.MPool) error {
	for len(s.compactAt) < len(s.vecs) {
		s.compactAt = append(s.compactAt, compactSlack)
	}
	for i, v := range s.vecs {
		if len(v.GetArea()) <= s.compactAt[i] {
			continue
		}
		live := 0
		for row := range v.Length() {
			if b := v.GetRawBytesAt(row); !v.IsNull(uint64(row)) && len(b) > types.VarlenaInlineSize {
				live += len(b)
			}
		}
		if len(v.GetArea())-live > live+compactSlack {
			c, err := v.CloneToFlatCompact(mp)
			if err != nil {
				return err
			}
			v.Free(mp)
			s.vecs[i] = c
		}
		s.compactAt[i] = 2*live + compactSlack
	}
	return nil
}

func (s *stateSet) free(mp *mpool.MPool) {
	for _, v := range s.vecs {
		v.Free(mp)
	}
	s.vecs, s.touched = nil, nil
}

func (s *stateSet) len() int { return len(s.touched) }

// allNull reports whether every column of state j is NULL.
func (s *stateSet) allNull(j int) bool {
	for _, v := range s.vecs {
		if !v.IsNull(uint64(j)) {
			return false
		}
	}
	return true
}

func (s *stateSet) hasNull(j int) bool {
	for _, v := range s.vecs {
		if v.IsNull(uint64(j)) {
			return true
		}
	}
	return false
}

// appendRow appends row j of src to s.
func (s *stateSet) appendRow(src *stateSet, j int, mp *mpool.MPool) error {
	for i, v := range s.vecs {
		if err := v.UnionOne(src.vecs[i], int64(j), mp); err != nil {
			return err
		}
	}
	s.touched = append(s.touched, src.touched[j])
	return nil
}

// appendRows appends rows sels of src to s.
func (s *stateSet) appendRows(src *stateSet, sels []int64, mp *mpool.MPool) error {
	for i, v := range s.vecs {
		if err := v.Union(src.vecs[i], sels, mp); err != nil {
			return err
		}
	}
	for _, j := range sels {
		s.touched = append(s.touched, src.touched[j])
	}
	return nil
}

// load appends to t the state of zero-based group g of s: the call's new
// state of it when it has one, else the stored one, the INITCOND when the
// group is untouched.
func (p *Program) load(t *stateSet, s *aggexec.States, g uint64, pending bool) error {
	if pending {
		if j, ok := p.pendingAt[g]; ok {
			return t.appendRow(&p.pending, j, p.mp)
		}
	}
	chunk, row := s.Pos(g)
	return p.loadAt(t, s, chunk, row)
}

// loadAt appends to t the state of row of chunk. A reservation runs before
// the executor grows the groups new rows reach: a group not grown yet is
// untouched.
func (p *Program) loadAt(t *stateSet, s *aggexec.States, chunk, row int) error {
	if chunk >= s.Chunks() || row >= s.Rows(chunk) || s.Column(chunk, p.flag).IsNull(uint64(row)) {
		for i, v := range t.vecs {
			if err := v.UnionOne(p.init[i], 0, p.mp); err != nil {
				return err
			}
		}
		t.touched = append(t.touched, false)
		return nil
	}
	for i, v := range t.vecs {
		if err := v.UnionOne(s.Column(chunk, p.phys[i]), int64(row), p.mp); err != nil {
			return err
		}
	}
	t.touched = append(t.touched, true)
	return nil
}

// setPending makes row j of src the new state of zero-based group g. An
// untouched state leaves the group as it is.
func (p *Program) setPending(g uint64, src *stateSet, j int) error {
	if !src.touched[j] {
		return nil
	}
	if k, ok := p.pendingAt[g]; ok {
		for i, v := range p.pending.vecs {
			if err := v.Copy(src.vecs[i], int64(k), int64(j), p.mp); err != nil {
				return err
			}
		}
		return nil
	}
	p.pendingAt[g] = p.pending.len()
	p.pendingGs = append(p.pendingGs, g)
	return p.pending.appendRow(src, j, p.mp)
}

func (p *Program) clearPending() {
	p.pending.reset()
	clear(p.pendingAt)
	p.pendingGs = p.pendingGs[:0]
	p.key = callKey{}
}

// apply writes the call's new states into s.
func (p *Program) apply(s *aggexec.States) error {
	mp := s.MPool()
	for k, g := range p.pendingGs {
		chunk, row := s.Pos(g)
		for i, v := range p.pending.vecs {
			if err := s.Column(chunk, p.phys[i]).Copy(v, int64(row), int64(k), mp); err != nil {
				return err
			}
		}
		if err := s.Column(chunk, p.flag).Copy(p.trueVec, int64(row), 0, mp); err != nil {
			return err
		}
	}
	p.clearPending()
	return nil
}

// reserve reserves room in s for the call's new states.
func (p *Program) reserve(s *aggexec.States, key callKey) error {
	groups := p.gs[:0]
	for _, g := range p.pendingGs {
		groups = append(groups, g+1)
	}
	p.gs = groups
	logical := p.logical
	err := s.ReserveArea(groups, func(col, i int) ([]byte, error) {
		v := p.pending.vecs[logical[col]]
		if v.IsNull(uint64(i)) {
			return nil, nil
		}
		return v.GetRawBytesAt(i), nil
	})
	if err != nil {
		p.clearPending()
		return err
	}
	p.key = key
	return nil
}

func fillKey(s *aggexec.States, offset int, groups []uint64) callKey {
	k := callKey{dst: s, offset: offset, n: len(groups)}
	if len(groups) != 0 {
		k.groups = &groups[0]
	}
	return k
}

func mergeKey(dst, src *aggexec.States, offset int, groups []uint64) callKey {
	k := fillKey(dst, offset, groups)
	k.src = src
	return k
}

func (p *Program) reserveFill(s *aggexec.States, offset int, groups []uint64, args []*vector.Vector) error {
	if err := p.computeStep(s, offset, groups, args); err != nil {
		p.clearPending()
		return err
	}
	return p.reserve(s, fillKey(s, offset, groups))
}

func (p *Program) reserveMerge(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
	if err := p.computeMerge(dst, groups, src, offset); err != nil {
		p.clearPending()
		return err
	}
	return p.reserve(dst, mergeKey(dst, src, offset, groups))
}

// step is the aggregate's Step. After its reservation, it applies the
// states the reservation computed: under an allocation account the executor
// reserves before each Step, and a reservation not followed by its Step is
// replaced by the next.
func (p *Program) step(s *aggexec.States, offset int, groups []uint64, args []*vector.Vector) error {
	if p.key != fillKey(s, offset, groups) {
		if err := p.computeStep(s, offset, groups, args); err != nil {
			p.clearPending()
			return err
		}
	}
	return p.apply(s)
}

// merge is the aggregate's Combine.
func (p *Program) merge(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
	if p.key != mergeKey(dst, src, offset, groups) {
		if err := p.computeMerge(dst, groups, src, offset); err != nil {
			p.clearPending()
			return err
		}
	}
	return p.apply(dst)
}

// computeStep computes the new states of the groups rows reach. A group
// takes its rows in order: one at a time when no group has more than one row
// in the call, or the aggregate has no COMBINEFUNC; otherwise each row
// becomes a state of its own, and a group's states combine in order.
func (p *Program) computeStep(s *aggexec.States, offset int, groups []uint64, args []*vector.Vector) error {
	p.clearPending()
	items := p.items[:0]
	for i, g := range groups {
		if g == aggexec.GroupNotMatched {
			continue
		}
		row := int64(offset + i)
		if p.sfuncStrict && anyNull(args, row) {
			// A strict SFUNC skips a row with a NULL argument.
			continue
		}
		items = append(items, item{row: row, g: g - 1})
	}
	p.items = items
	if len(items) == 0 {
		return nil
	}
	m := p.occurrences(items)
	if m == 1 || p.combine == nil {
		// Round k takes the k-th row of each group: order the items by
		// occurrence, keeping row order within a round.
		starts := slices.Grow(p.starts[:0], int(m)+1)[:int(m)+1]
		clear(starts)
		for _, k := range p.occ {
			starts[k+1]++
		}
		for k := 1; k <= int(m); k++ {
			starts[k] += starts[k-1]
		}
		round := slices.Grow(p.round[:0], len(items))[:len(items)]
		at := append(p.idx[:0], starts[:m]...)
		for j, it := range items {
			k := p.occ[j]
			round[at[k]] = it
			at[k]++
		}
		p.starts, p.round, p.idx = starts, round, at
		for k := range int(m) {
			if err := p.stepRows(s, round[starts[k]:starts[k+1]], args); err != nil {
				return err
			}
			if m > 1 && p.varlena {
				if err := p.pending.compact(p.mp); err != nil {
					return err
				}
			}
		}
		return nil
	}
	p.part.reset()
	if err := p.rowStates(items, args, &p.part); err != nil {
		return err
	}
	gs := p.foldGs[:0]
	for _, it := range items {
		gs = append(gs, it.g)
	}
	p.foldGs = gs
	return p.fold(s, gs, &p.part)
}

// computeMerge computes the new states of the groups src's states merge
// into.
func (p *Program) computeMerge(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
	p.clearPending()
	p.part.reset()
	gs := p.foldGs[:0]
	for i, g := range groups {
		if g == aggexec.GroupNotMatched {
			continue
		}
		chunk, row := src.Pos(uint64(offset + i))
		if err := p.loadAt(&p.part, src, chunk, row); err != nil {
			return err
		}
		gs = append(gs, g-1)
	}
	p.foldGs = gs
	if len(gs) == 0 {
		return nil
	}
	return p.fold(dst, gs, &p.part)
}

// occurrences sets p.occ[j] to the number of earlier items of item j's
// group, and returns the most items of a group.
func (p *Program) occurrences(items []item) int32 {
	clear(p.counts)
	p.occ = slices.Grow(p.occ[:0], len(items))[:len(items)]
	m := int32(0)
	for j, it := range items {
		c := p.counts[it.g]
		p.occ[j] = c
		p.counts[it.g] = c + 1
		m = max(m, c+1)
	}
	return m
}

func anyNull(args []*vector.Vector, row int64) bool {
	for _, a := range args {
		if a.IsNull(uint64(row)) {
			return true
		}
	}
	return false
}

// stepRows takes each row into its group, of which it is the only row.
func (p *Program) stepRows(s *aggexec.States, items []item, args []*vector.Vector) error {
	cur := &p.cur
	cur.reset()
	for _, it := range items {
		if err := p.load(cur, s, it.g, true); err != nil {
			return err
		}
	}
	calls := p.calls[:0]
	for j, it := range items {
		switch {
		case p.firstIsState && !cur.touched[j]:
			// The group's first row: its argument becomes the state.
			if err := p.out.setArg(args[0], it.row, p.mp); err != nil {
				return err
			}
			if err := p.setPending(it.g, &p.out, 0); err != nil {
				return err
			}
		case p.sfuncStrict && cur.hasNull(j):
			// A strict SFUNC leaves a NULL state alone.
		default:
			calls = append(calls, j)
		}
	}
	p.calls = calls
	if len(calls) == 0 {
		return nil
	}
	sels := p.sels[:0]
	for _, j := range calls {
		sels = append(sels, int64(j))
	}
	p.sels = sels
	stateCols := cur.vecs
	if len(calls) != len(items) {
		p.tmp.reset()
		if err := p.tmp.appendRows(cur, sels, p.mp); err != nil {
			return err
		}
		stateCols = p.tmp.vecs
	}
	sels = sels[:0]
	for _, j := range calls {
		sels = append(sels, items[j].row)
	}
	p.sels = sels
	if err := p.gatherArgs(args, sels); err != nil {
		return err
	}
	p.out.reset()
	if err := p.eval(p.sfunc, p.sfuncShared, stateCols, p.argCols, len(calls), &p.out); err != nil {
		return err
	}
	for c, j := range calls {
		if err := p.setPending(items[j].g, &p.out, c); err != nil {
			return err
		}
	}
	return nil
}

// setArg makes s one state: row of arg.
func (s *stateSet) setArg(arg *vector.Vector, row int64, mp *mpool.MPool) error {
	s.reset()
	if err := s.vecs[0].UnionOne(arg, row, mp); err != nil {
		return err
	}
	s.touched = append(s.touched, true)
	return nil
}

// gatherArgs sets p.argCols to rows sels of args.
func (p *Program) gatherArgs(args []*vector.Vector, sels []int64) error {
	for len(p.argCols) < len(args) {
		p.argCols = append(p.argCols, vector.NewVec(*args[len(p.argCols)].GetType(), p.mp))
	}
	p.argCols = p.argCols[:len(args)]
	for i, a := range args {
		v := p.argCols[i]
		v.CleanOnlyData()
		if err := v.Union(a, sels, p.mp); err != nil {
			return err
		}
	}
	return nil
}

// rowStates appends to out the state each row makes from the INITCOND.
func (p *Program) rowStates(items []item, args []*vector.Vector, out *stateSet) error {
	sels := p.sels[:0]
	for _, it := range items {
		sels = append(sels, it.row)
	}
	p.sels = sels
	if p.firstIsState {
		if err := out.vecs[0].Union(args[0], sels, p.mp); err != nil {
			return err
		}
		for range items {
			out.touched = append(out.touched, true)
		}
		return nil
	}
	for i, v := range p.initCols {
		v.CleanOnlyData()
		for range items {
			if err := v.UnionOne(p.init[i], 0, p.mp); err != nil {
				return err
			}
		}
	}
	if err := p.gatherArgs(args, sels); err != nil {
		return err
	}
	return p.eval(p.sfunc, p.sfuncShared, p.initCols, p.argCols, len(items), out)
}

// fold combines the states of part into their groups, gs[j] being the
// zero-based group of state j: first a group's states pairwise, adjacent
// ones only so that their order holds, then the result into the group.
func (p *Program) fold(s *aggexec.States, gs []uint64, part *stateSet) error {
	idx := p.idx[:0]
	for j := range gs {
		idx = append(idx, j)
	}
	slices.SortStableFunc(idx, func(a, b int) int {
		switch {
		case gs[a] < gs[b]:
			return -1
		case gs[a] > gs[b]:
			return 1
		}
		return 0
	})
	p.idx = idx
	sels := p.sels[:0]
	ordered := p.ordered[:0]
	for _, j := range idx {
		sels = append(sels, int64(j))
		ordered = append(ordered, gs[j])
	}
	p.sels = sels
	defer func() { p.ordered = ordered }()
	cur, next := &p.tmp, &p.next
	cur.reset()
	if err := cur.appendRows(part, sels, p.mp); err != nil {
		return err
	}
	for {
		pairs := p.pairs[:0]
		nextGs := p.nextGs[:0]
		for k := 0; k < len(ordered); {
			if k+1 < len(ordered) && ordered[k] == ordered[k+1] {
				pairs = append(pairs, pair{l: k, r: k + 1})
				k += 2
			} else {
				pairs = append(pairs, pair{l: k, r: -1})
				k++
			}
			nextGs = append(nextGs, ordered[k-1])
		}
		p.pairs, p.nextGs = pairs, nextGs
		if len(pairs) == len(ordered) {
			break
		}
		if err := p.combinePairs(cur, cur, pairs, next); err != nil {
			return err
		}
		cur, next = next, cur
		ordered = append(ordered[:0], nextGs...)
	}
	// One state per group now: combine it into the group's.
	stored := &p.cur
	stored.reset()
	pairs := p.pairs[:0]
	for k, g := range ordered {
		if err := p.load(stored, s, g, false); err != nil {
			return err
		}
		pairs = append(pairs, pair{l: k, r: k})
	}
	p.pairs = pairs
	p.out.reset()
	if err := p.combinePairs(stored, cur, pairs, &p.out); err != nil {
		return err
	}
	for k, g := range ordered {
		if err := p.setPending(g, &p.out, k); err != nil {
			return err
		}
	}
	return nil
}

// combinePairs sets out to the combine of each pair, left from l and right
// from r; a pair without a right (r < 0) is its left. An untouched state is
// the identity, and a strict COMBINEFUNC leaves a NULL state alone and is
// not called with a NULL one.
func (p *Program) combinePairs(l, r *stateSet, pairs []pair, out *stateSet) error {
	calls := p.calls[:0]
	for k := range pairs {
		pr := &pairs[k]
		switch {
		case pr.r < 0 || !r.touched[pr.r]:
			pr.take = 1
		case !l.touched[pr.l]:
			pr.take = 2
		case p.combineStrict && (r.hasNull(pr.r) || l.hasNull(pr.l)):
			pr.take = 1
		default:
			pr.take, pr.call = 0, len(calls)
			calls = append(calls, k)
		}
	}
	p.calls = calls
	results := &p.out
	if out == results {
		results = &p.part
	}
	results.reset()
	if len(calls) != 0 {
		// The arguments of COMBINEFUNC: the left states, then the right.
		left, right := p.inputCols(2 * len(p.state))
		sels := p.sels[:0]
		for _, k := range calls {
			sels = append(sels, int64(pairs[k].l))
		}
		for i, v := range left {
			v.CleanOnlyData()
			if err := v.Union(l.vecs[i], sels, p.mp); err != nil {
				return err
			}
		}
		sels = sels[:0]
		for _, k := range calls {
			sels = append(sels, int64(pairs[k].r))
		}
		p.sels = sels
		for i, v := range right {
			v.CleanOnlyData()
			if err := v.Union(r.vecs[i], sels, p.mp); err != nil {
				return err
			}
		}
		if err := p.eval(p.combine, p.combineShared, left, right, len(calls), results); err != nil {
			return err
		}
	}
	out.reset()
	for _, pr := range pairs {
		var err error
		switch pr.take {
		case 0:
			err = out.appendRow(results, pr.call, p.mp)
		case 1:
			err = out.appendRow(l, pr.l, p.mp)
		default:
			err = out.appendRow(r, pr.r, p.mp)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// inputCols returns 2 x N vectors of the state types, for the left and
// right states of COMBINEFUNC.
func (p *Program) inputCols(n int) (left, right []*vector.Vector) {
	for len(p.inputs) < n {
		p.inputs = append(p.inputs, vector.NewVec(p.state[len(p.inputs)%len(p.state)], p.mp))
	}
	return p.inputs[:n/2], p.inputs[n/2 : n]
}

// eval evaluates exprs over the columns first and then second, n rows, and
// appends their results, touched states, to out.
func (p *Program) eval(
	exprs []colexec.ExpressionExecutor, shared *colexec.SharedSubexpressions,
	first, second []*vector.Vector, n int, out *stateSet,
) error {
	p.in.Vecs = append(append(p.in.Vecs[:0], first...), second...)
	p.in.SetRowCount(n)
	shared.NewBatch()
	for i, e := range exprs {
		v, err := e.Eval(p.proc, []*batch.Batch{p.in}, nil)
		if err != nil {
			return err
		}
		if err = appendResult(out.vecs[i], v, n, p.mp); err != nil {
			return err
		}
	}
	for range n {
		out.touched = append(out.touched, true)
	}
	return nil
}

// appendResult appends the n rows of an evaluation's result v to dst.
func appendResult(dst, v *vector.Vector, n int, mp *mpool.MPool) error {
	if v.IsConst() {
		for range n {
			if err := dst.UnionOne(v, 0, mp); err != nil {
				return err
			}
		}
		return nil
	}
	return dst.UnionBatch(v, 0, n, nil, mp)
}

// finalize is the aggregate's Final: FINALFUNC over the states of the
// chunk's groups, or the state.
func (p *Program) finalize(s *aggexec.States, chunk int, out *vector.Vector) error {
	n := s.Rows(chunk)
	cur := &p.cur
	cur.reset()
	for row := range n {
		if err := p.loadAt(cur, s, chunk, row); err != nil {
			return err
		}
	}
	if p.final == nil {
		return out.UnionBatch(cur.vecs[0], 0, n, nil, out.MPool())
	}
	p.in.Vecs = append(p.in.Vecs[:0], cur.vecs...)
	p.in.SetRowCount(n)
	v, err := p.final.Eval(p.proc, []*batch.Batch{p.in}, nil)
	if err != nil {
		return err
	}
	return appendResult(out, v, n, out.MPool())
}

// slidingGroup is the one group of a sliding executor.
var slidingGroup = []uint64{1}

// slidingAdd steps row into the one group. live counts the rows of the
// state: a strict MSFUNC skips a row with a NULL argument. MSFUNC may not
// return a state of all NULL, which MINVFUNC returns to ask for a recompute
// (PostgreSQL's rule).
func (p *Program) slidingAdd(s *aggexec.States, row int, args []*vector.Vector, live *int64) error {
	if p.sfuncStrict && anyNull(args, int64(row)) {
		return nil
	}
	*live++
	if err := p.computeStep(s, row, slidingGroup, args); err != nil {
		p.clearPending()
		return err
	}
	if len(p.pendingGs) != 0 && p.pending.allNull(0) {
		p.clearPending()
		return moerr.NewInvalidInputNoCtxf("MSFUNC of aggregate %s returned NULL", p.name)
	}
	return p.applySliding(s)
}

// applySliding writes the new state of a sliding kernel, reserving its
// growth first: the executor reserves none for a kernel.
func (p *Program) applySliding(s *aggexec.States) error {
	if p.varlena {
		if err := p.reserve(s, callKey{}); err != nil {
			return err
		}
	}
	return p.apply(s)
}

// slidingRemove takes row, which slidingAdd added, out of the one group:
// the last row leaves the INITCOND, and another MINVFUNC's state. A state
// of all NULL from MINVFUNC means it cannot take the row out, and the
// window recomputes the frame (aggexec.ErrWindowRecompute), as PostgreSQL.
func (p *Program) slidingRemove(s *aggexec.States, row int, args []*vector.Vector, live *int64) error {
	if p.invStrict && anyNull(args, int64(row)) {
		return nil
	}
	*live--
	chunk, at := s.Pos(0)
	if *live == 0 {
		s.Column(chunk, p.flag).SetNull(uint64(at))
		return nil
	}
	p.clearPending()
	cur := &p.cur
	cur.reset()
	if err := p.loadAt(cur, s, chunk, at); err != nil {
		return err
	}
	if p.invStrict && cur.hasNull(0) {
		// A strict MINVFUNC is not called on a NULL state, which a strict
		// MSFUNC left alone: the frame is recomputed.
		return aggexec.ErrWindowRecompute
	}
	p.sels = append(p.sels[:0], int64(row))
	if err := p.gatherArgs(args, p.sels); err != nil {
		return err
	}
	p.out.reset()
	if err := p.eval(p.inv, p.invShared, cur.vecs, p.argCols, 1, &p.out); err != nil {
		return err
	}
	if p.out.allNull(0) {
		return aggexec.ErrWindowRecompute
	}
	if err := p.setPending(0, &p.out, 0); err != nil {
		p.clearPending()
		return err
	}
	return p.applySliding(s)
}

// computeCopy makes src's states the new states of groups of dst. The
// window merges a frame's state into an output row's group once, so the
// group is untouched and a copy is the merge.
func (p *Program) computeCopy(dst *aggexec.States, groups []uint64, src *aggexec.States, offset int) error {
	p.clearPending()
	p.part.reset()
	for i, g := range groups {
		chunk, row := src.Pos(uint64(offset + i))
		if err := p.loadAt(&p.part, src, chunk, row); err != nil {
			return err
		}
		if err := p.setPending(g-1, &p.part, p.part.len()-1); err != nil {
			return err
		}
	}
	return nil
}
