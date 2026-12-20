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

package aggexec

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/arenaskl"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// AggregateDef describes one aggregate, builtin or user-defined: its state
// columns and the functions that fold rows into them. groupAggExec owns
// everything else (storage, intermediate and spill encoding, memory
// accounting and preflight), so an aggregate is only this value.
// See docs/rfcs/20261211_aggregate_framework_and_uda.md, section 1.
type AggregateDef struct {
	// Name names the definition, or a builtin's choice of kernels for its
	// argument types, in errors and tests.
	Name   string
	Args   []types.Type
	Result types.Type
	State  []StateColumn

	// Step folds input rows into state. Row offset+i belongs to group
	// groups[i]-1; GroupNotMatched skips the row. Several rows may share a
	// group and are folded in row order.
	Step StepFunc
	// Combine folds src group srcOffset+i into dst group groups[i]-1
	// (GroupNotMatched skips). It must leave src unchanged; dst and src may
	// be the same States. Nil, for a definition whose state is not SavedArgs:
	// its states do not merge, so it runs in one stage and its executor does
	// not spill (CanMerge).
	Combine CombineFunc
	// Final appends the result of each group of one state chunk to out, in
	// group order, growing out through out.MPool(). A nil Final means state
	// column 0, of the result type, is the result.
	Final FinalFunc
	// Configure takes the aggregate's configuration, the plan's encoded
	// AggregateConfig, before any row. Nil: the aggregate takes none. The
	// executor merges only states of the same configuration.
	Configure func(config []byte) error
	// Runtime is what the executor holds for the aggregate outside its
	// groups. Nil: nothing.
	Runtime AggRuntime

	// ReserveFill and ReserveMerge, with VarlenaGrowth GrowthReserved,
	// reserve through States.ReserveArea the bytes Step and Combine will
	// add to the varlena state columns for the same call. The executor calls
	// them under an allocation account, before Step and Combine, which must
	// then not fail for want of memory.
	ReserveFill  func(s *States, offset int, groups []uint64, args []*vector.Vector) error
	ReserveMerge func(dst *States, groups []uint64, src *States, srcOffset int) error

	// Kernels are faster forms of Step for particular calls.
	Kernels AggregateKernels

	Props AggregateProps
}

// AggregateKernels are optional forms of Step. Each must leave the state as
// Step would for the same rows. The factory builds a definition per
// executor, and picks the kernels for its argument types.
type AggregateKernels struct {
	// StepGroup folds rows offset to offset+n-1 into the zero-based group.
	// BulkFill and single-group execution call it, instead of Step with a
	// vector of one group id.
	StepGroup func(s *States, group uint64, offset, n int, args []*vector.Vector) error
	// StepCounted is Step given counts[g], the number of rows of group id g
	// (CountGroupRows), which a group operator counts once for all its
	// aggregates.
	StepCounted func(s *States, offset int, groups []uint64, args []*vector.Vector, counts *[RowCountSlots]int64) error
	// StepInt64 is Step given a decimal argument as the int64 coefficients
	// of its values, none NULL, when PrefersInt64 says the state takes it on
	// its fastest path (Int64DecimalFiller). counts may be nil.
	PrefersInt64 func(s *States) bool
	StepInt64    func(s *States, offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error
	// SlidingAdd adds a row to group 0, and SlidingRemove removes one that
	// was added, so a window can slide its frame instead of evaluating each
	// one. live is the executor's count for the kernel of the rows in the
	// frame; it is zero when the state is. Nil: the window evaluates frames.
	SlidingAdd    func(s *States, row int, args []*vector.Vector, live *int64) error
	SlidingRemove func(s *States, row int, args []*vector.Vector, live *int64) error
}

// InitKind is the value a state column holds for a group that no row has
// reached yet.
type InitKind uint8

const (
	InitNull InitKind = iota
	InitZero
)

// StateKind is how a state column holds a group's state.
type StateKind uint8

const (
	// StateTyped: a vector of Type, one row per group.
	StateTyped StateKind = iota
	// StateObject: one AggObject per group, made by Object.New the first
	// time a row or a partial state reaches the group. Before that the
	// group has none, which is its empty state.
	StateObject
	// StateSavedArgs: each group's argument rows, kept by the executor and
	// read by Final (States.SavedRows, States.EachSaved). Rows with a NULL
	// argument are not kept; under DISTINCT a group keeps each distinct
	// argument once. It is the definition's only state column, and its
	// Combine is the executor's: a group takes the rows of the groups merged
	// into it. Step, when given, checks the rows and calls States.Save.
	StateSavedArgs
)

// StateColumn is one column of an aggregate's per-group state.
type StateColumn struct {
	// Type is the column's type. An Object column has none.
	Type types.Type
	Init InitKind
	Kind StateKind
	// Object describes an Object column.
	Object *ObjectSpec
	// Encode, on a SavedArgs column, makes the entry each row saves in place
	// of its arguments; the Step is SaveEncoded. The column then keeps every
	// row, NULLs included, in input order, and leaves DISTINCT to Final
	// (States.Distinct). Nil: the column saves the arguments.
	Encode SavedEncoder
	// EncodeDistinct, with Encode, says whether under DISTINCT the executor
	// keeps each distinct entry once instead, in the order of their first
	// rows and with those rows' tags (RowEncoder.Tag, EachSavedTagged). The
	// executor asks when it is built and again after Configure.
	EncodeDistinct func() bool
}

// AggObject is the state of one group in an Object column: a sketch, a
// bitmap, anything that is not a row of a vector. It encodes itself for
// partial results and spill, and owns memory it took from the executor's
// pool; Free returns it.
type AggObject interface {
	// MarshaledSize is the number of bytes MarshalTo writes.
	MarshaledSize() int
	MarshalTo(w io.Writer) error
	// UnmarshalFromReader reads what MarshalTo wrote, into a new object.
	UnmarshalFromReader(r io.Reader) error
	// Size is the number of bytes the object retains.
	Size() int64
	Free()
}

// AggRuntime is what an executor of a definition holds outside its groups:
// memory charged for its configuration, a device engine, rows Step buffers
// before they reach their groups. The factory makes one per executor.
type AggRuntime interface {
	// SetAllocationAccount charges allocation, the executor's account, for
	// what the runtime holds; ClearAllocationAccount returns the charge.
	SetAllocationAccount(allocation *AllocationAccount) error
	ClearAllocationAccount()
	// Sync folds buffered rows into their groups. The executor calls it
	// before it reads its groups: to flush or save them, and as a merge
	// source.
	Sync(s *States) error
	// Size is the number of bytes the runtime retains.
	Size() int64
	Free()
}

// AggSpiller is an AggRuntime that may move its executor's saved arguments
// to disk, for an executor whose result no partial state carries on (the
// group operator's last stage, a window). The executor calls Grown after
// each batch it takes, and refuses to save a state, or merge from one, that
// Spilled; its Sync, before Flush, may move the rest to disk too.
type AggSpiller interface {
	AggRuntime
	Grown(s *States) error
	Spilled() bool
}

// batchGroups numbers the groups of a preflight's batch in the order they
// first appear, for a ReserveFill or ReserveMerge that sums per group.
type batchGroups struct {
	index  map[uint64]int
	groups []uint64
}

func (b *batchGroups) reset() {
	clear(b.index)
	b.groups = b.groups[:0]
}

// add returns the number of group, and whether it is new.
func (b *batchGroups) add(group uint64) (int, bool) {
	if b.index == nil {
		b.index = make(map[uint64]int)
	}
	if i, ok := b.index[group]; ok {
		return i, false
	}
	i := len(b.groups)
	b.index[group] = i
	b.groups = append(b.groups, group)
	return i, true
}

// ObjectSpec describes an Object state column. An aggregate has at most one,
// and it is its last state column.
type ObjectSpec struct {
	// New makes the object of a group. It allocates from mp, which is the
	// executor's pool and, when the executor has an allocation account,
	// charges it; allocation is that account, or nil.
	New func(mp *mpool.MPool, allocation *AllocationAccount) (AggObject, error)
	// Strict: Step leaves a group alone for a row with a NULL argument, so
	// such a row does not make its group's object.
	Strict bool
	// ReserveFill reserves, before Step runs over the same rows, whatever
	// Step allocates other than the objects themselves: the executor makes
	// those first. Step must then not fail for want of memory. Nil: Step
	// allocates nothing else.
	ReserveFill func(s *States, offset int, groups []uint64, args []*vector.Vector) error
	// ReserveMerge is ReserveFill for Combine.
	ReserveMerge func(dst *States, groups []uint64, src *States, srcOffset int) error
}

// GrowthKind bounds how Step and Combine grow varlena state, so the executor
// can reserve memory for a batch before anything is published.
type GrowthKind uint8

const (
	// GrowthNone: every state column is fixed width.
	GrowthNone GrowthKind = iota
	// GrowthArgBytes: a varlena state column i holds values of argument i,
	// of its type. Step stores each row routed to a group at most once in
	// column i, and Combine each source group at most once, so a batch grows
	// the column by at most the bytes of those values. Replaced values stay
	// in the area until the executor compacts it.
	GrowthArgBytes
	// GrowthReserved: the definition's ReserveFill and ReserveMerge reserve
	// what Step and Combine add to its varlena state columns, which are
	// among its first three.
	GrowthReserved
)

// AggregateProps are the properties of an aggregate the executor needs.
type AggregateProps struct {
	VarlenaGrowth GrowthKind
	// StatsSeed writes a statistics partial result (a MIN, MAX or COUNT the
	// optimizer read from metadata) into group 0 of seed, a one-group state
	// of this aggregate. The executor combines it into every group when it
	// flushes. Nil: the aggregate takes no statistics partial.
	StatsSeed func(seed *States, value any) error
	// DistinctInsensitive: the executor ignores DISTINCT, because it does
	// not change the result (MIN, MAX) or the aggregate never took it.
	DistinctInsensitive bool
	// NoDistinct: the aggregate does not take DISTINCT.
	NoDistinct bool
	// CountsDistinct: under DISTINCT the result is the number of distinct
	// argument tuples (COUNT). The executor returns it without running Step,
	// and supports the exact COUNT(DISTINCT) spill (distinct_spill.go).
	CountsDistinct bool
	// RowsOnly: Step reads the number of rows, never the arguments
	// (COUNT(*)).
	RowsOnly bool
	// NarrowState: state column 0 is a decimal sum that new chunks keep in
	// an int64 while it fits (narrow_state.go). Kernels widen it before an
	// add that would overflow; the executor widens it before anything else
	// reads it.
	NarrowState bool
}

type StepFunc func(s *States, offset int, groups []uint64, args []*vector.Vector) error
type CombineFunc func(dst *States, groups []uint64, src *States, srcOffset int) error
type FinalFunc func(s *States, chunk int, out *vector.Vector) error

// States is an aggregate's view of its state columns. Groups are stored in
// chunks of AggBatchSize; resolve the chunk once per change of chunk, not
// per row.
type States struct {
	ae *aggExec
	// ctx is the context of the Flush running, for a Final to stop on.
	ctx context.Context
	// encode is the SavedArgs column's Encode, and distinct the query's
	// DISTINCT, which such a column leaves to Final.
	encode   SavedEncoder
	distinct bool
	// varlena lists the varlena state columns.
	varlena []int
}

// Context is, during Final, the context of the Flush: a long Final checks
// it now and then.
func (s *States) Context() context.Context {
	if s.ctx == nil {
		return context.Background()
	}
	return s.ctx
}

// Pos returns the chunk and the row in that chunk of a zero-based group.
func (s *States) Pos(group uint64) (chunk int, row int) {
	x, y := s.ae.getXY(group)
	return x, int(y)
}

// Object returns the object of row of chunk in the Object column, making it
// when the group has none. After a preflight the group takes the object the
// preflight made.
func (s *States) Object(chunk, row int) (AggObject, error) {
	st := &s.ae.state[chunk]
	if obj := st.objects[row]; obj != nil {
		return obj, nil
	}
	if obj, ok := s.ae.pendingObjects[objectKey(chunk, uint16(row))]; ok {
		delete(s.ae.pendingObjects, objectKey(chunk, uint16(row)))
		st.objects[row] = obj
		return obj, nil
	}
	obj, err := s.ae.makeObject(s.ae.mp, s.ae.allocation)
	if err != nil {
		return nil, err
	}
	st.objects[row] = obj
	return obj, nil
}

// ReservedObject returns, in a ReserveFill or ReserveMerge, the object of
// group, a group number as in Step's groups: the executor has made the
// object of every group a row reaches. Its state chunk may not be grown yet.
func (s *States) ReservedObject(group uint64) (AggObject, error) {
	x, y, state, err := s.ae.validatePreflightTarget(group)
	if err != nil {
		return nil, err
	}
	if state == nil || int(y) >= len(state.objects) {
		return nil, mpool.ErrAllocationAccountInvariant
	}
	if obj := state.objects[y]; obj != nil {
		return obj, nil
	}
	if obj, ok := s.ae.pendingObjects[objectKey(x, y)]; ok {
		return obj, nil
	}
	return nil, mpool.ErrAllocationAccountInvariant
}

// PeekObject returns the object of row of chunk, or nil when the group has
// none.
func (s *States) PeekObject(chunk, row int) AggObject {
	if obj := s.ae.state[chunk].objects[row]; obj != nil {
		return obj
	}
	return nil
}

// Save keeps the argument rows of Step's call in their groups, for a
// SavedArgs column.
func (s *States) Save(offset int, groups []uint64, args []*vector.Vector) error {
	return s.ae.batchFillArgs(offset, groups, args, s.ae.isDistinct)
}

// SavedRows returns the number of argument rows row of chunk keeps.
func (s *States) SavedRows(chunk, row int) int {
	return int(s.ae.state[chunk].argCnt[row])
}

// EachSaved calls fn with each argument row row of chunk keeps: in the order
// they arrived, or under DISTINCT in no particular order. One argument is its
// raw bytes (vector.GetRawBytesAt); several are each a 4-byte big-endian
// length and the bytes (SplitSaved). The bytes are valid only during the
// call.
func (s *States) EachSaved(chunk, row int, fn func(arg []byte) error) error {
	info := &s.ae.aggInfo
	if info.preserveDistinctInputOrder {
		return s.EachSavedTagged(chunk, row, func(entry []byte, _ uint64) error {
			return fn(entry)
		})
	}
	return s.ae.state[chunk].iterWithValue(uint16(row), func(k, value []byte) error {
		return fn(aggPayloadFromKeyValue(info, k, value))
	})
}

// SaveArgs is the Step of a SavedArgs definition that checks nothing.
func SaveArgs(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	return s.Save(offset, groups, args)
}

// SplitSaved returns the arguments of a saved row of several arguments, in
// args; it fails when row does not hold len(args) of them.
func SplitSaved(row []byte, args [][]byte) error {
	for i := range args {
		if len(row) < 4 {
			return moerr.NewInternalErrorNoCtx("aggregate has an invalid saved row")
		}
		n := binary.BigEndian.Uint32(row)
		if uint64(n) > uint64(len(row)-4) {
			return moerr.NewInternalErrorNoCtx("aggregate has an invalid saved row")
		}
		args[i], row = row[4:4+n], row[4+n:]
	}
	if len(row) != 0 {
		return moerr.NewInternalErrorNoCtx("aggregate has an invalid saved row")
	}
	return nil
}

// emptyArgArenaSize is the arena size of an empty skiplist: its head and
// tail nodes.
var emptyArgArenaSize = int64(arenaskl.NewSkiplist(
	arenaskl.NewArena(make([]byte, 4096)), bytes.Compare).Size())

// savedBytes is the memory the saved arguments take. An empty chunk counts
// nothing, so many empty chunks do not look like saved arguments.
func (s *States) savedBytes() int64 {
	var n int64
	for i := range s.ae.state {
		st := &s.ae.state[i]
		n += st.denseVals.size()
		if st.argSkl != nil {
			n += max(int64(st.argSkl.Arena().Size())-emptyArgArenaSize, 0)
		}
	}
	return n
}

// clearSaved drops every group's saved arguments, keeping the groups.
func (s *States) clearSaved() error {
	n := s.ae.GetNumGroups()
	s.ae.Free()
	return s.ae.GroupGrow(n)
}

// ReserveArea reserves, in a ReserveFill or ReserveMerge, room in the
// varlena state columns for the values a call will store: value(col, i) is
// the value it stores in column col of group groups[i] (a group number as in
// Step's groups), or nil.
func (s *States) ReserveArea(groups []uint64, value func(col, i int) ([]byte, error)) error {
	return s.ae.reserveVarlena(s.varlena, groups, value)
}

// Scratch returns n bytes of the executor's scratch buffer, growing it when
// it is shorter. A ReserveFill grows it, so that Step, asking for no more,
// does not allocate.
func (s *States) Scratch(n int) ([]byte, error) {
	return s.ae.resizeObjectScratch(n)
}

// Columns returns the state columns of chunk.
func (s *States) Columns(chunk int) []*vector.Vector {
	return s.ae.state[chunk].vecs
}

// Column returns state column col of chunk.
func (s *States) Column(chunk, col int) *vector.Vector {
	return s.ae.state[chunk].vecs[col]
}

// Chunks returns the number of state chunks.
func (s *States) Chunks() int { return len(s.ae.state) }

// Rows returns the number of groups in chunk.
func (s *States) Rows(chunk int) int { return int(s.ae.state[chunk].length) }

// MPool is the pool state vectors are allocated from.
func (s *States) MPool() *mpool.MPool { return s.ae.mp }

// AggregateFactory builds the definition of an aggregate for its argument
// types.
type AggregateFactory func(args []types.Type) (*AggregateDef, error)

var aggregateRegistry = map[int64]AggregateFactory{}

// RegisterAggregate registers the factory of aggregate id. Builtins register
// in init().
func RegisterAggregate(id int64, factory AggregateFactory) {
	if _, ok := aggregateRegistry[id]; ok {
		panic(moerr.NewInternalErrorNoCtxf("aggregate %d registered twice", id))
	}
	aggregateRegistry[id] = factory
}

// ignoresDistinct marks the definitions of factory DistinctInsensitive.
func ignoresDistinct(factory AggregateFactory) AggregateFactory {
	return func(args []types.Type) (*AggregateDef, error) {
		def, err := factory(args)
		if def != nil {
			def.Props.DistinctInsensitive = true
		}
		return def, err
	}
}

// makeRegisteredAggExec builds the executor of a registered aggregate. ok is
// false when id has no registration.
func makeRegisteredAggExec(
	mp *mpool.MPool, id int64, distinct bool, params []types.Type,
) (exec AggFuncExec, ok bool, err error) {
	factory, ok := aggregateRegistry[id]
	if !ok {
		return nil, false, nil
	}
	def, err := factory(params)
	if err != nil {
		return nil, true, err
	}
	exec, err = newGroupAggExec(mp, id, def, distinct)
	return exec, true, err
}
