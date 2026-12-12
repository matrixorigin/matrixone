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
	// Final returns the result vector of one state chunk. A nil Final means
	// the aggregate has one state column of the result type, which is the
	// result.
	Final FinalFunc

	Props AggregateProps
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
}

type StepFunc func(s *States, offset int, groups []uint64, args []*vector.Vector) error
type CombineFunc func(dst *States, groups []uint64, src *States, srcOffset int) error
type FinalFunc func(s *States, chunk int) (*vector.Vector, error)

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

// TakeColumn detaches state column col of chunk and returns it: the caller
// owns it from then on. Final uses it to return a state column as the
// result.
func (s *States) TakeColumn(chunk, col int) *vector.Vector {
	v := s.ae.state[chunk].vecs[col]
	s.ae.state[chunk].vecs[col] = nil
	return v
}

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

// makeRegisteredAggExec builds the executor of a registered aggregate. ok is
// false when id has no registration.
func makeRegisteredAggExec(
	mp *mpool.MPool, id int64, params []types.Type,
) (exec AggFuncExec, ok bool, err error) {
	factory, ok := aggregateRegistry[id]
	if !ok {
		return nil, false, nil
	}
	def, err := factory(params)
	if err != nil {
		return nil, true, err
	}
	exec, err = newGroupAggExec(mp, id, def)
	return exec, true, err
}
