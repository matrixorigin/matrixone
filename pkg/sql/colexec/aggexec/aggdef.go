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
	// be the same States.
	Combine CombineFunc
	// Final appends the result of each group of one state chunk to out, in
	// group order, growing out through out.MPool(). A nil Final means state
	// column 0, of the result type, is the result.
	Final FinalFunc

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

// StateColumn is one column of an aggregate's per-group state.
type StateColumn struct {
	Type types.Type
	Init InitKind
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
}

// Pos returns the chunk and the row in that chunk of a zero-based group.
func (s *States) Pos(group uint64) (chunk int, row int) {
	x, y := s.ae.getXY(group)
	return x, int(y)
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
