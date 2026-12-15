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

package dependent

import (
	"reflect"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var (
	dependentUpdateBatchBytes     = uint64(reflect.TypeFor[batch.Batch]().Size())
	dependentUpdateVectorPtrBytes = uint64(reflect.TypeFor[*vector.Vector]().Size())
	dependentUpdateFramePtrBytes  = uint64(reflect.TypeFor[*colexec.DependentExpressionFrame]().Size())
)

// SequentialDependentUpdater evaluates an ordered sequence of dependent
// assignment expressions against (current, incoming), yielding continuations
// across correlated subqueries without publishing partial state.
type SequentialDependentUpdater struct {
	Updates    []*colexec.DependentExpressionProgram
	UpdateCols []int32

	frames   []*colexec.DependentExpressionFrame
	values   []*vector.Vector
	image    *batch.Batch
	pc       int
	consumed bool
	budget   *process.ExecutionResourceGeneration
	charged  uint64
	factory  colexec.DependentProgramFactory
	alloc    *mpool.MPool
	pending  vm.Continuation
}

func (u *SequentialDependentUpdater) Bind(factory colexec.DependentProgramFactory, alloc *mpool.MPool) {
	u.factory = factory
	u.alloc = alloc
}

func (u *SequentialDependentUpdater) Update(p *process.Process, current, incoming *batch.Batch) ([]*vector.Vector, error) {
	if u.consumed {
		u.Close()
	}
	if u.image == nil {
		budget, err := p.GetExecutionResourceBudget()
		if err != nil {
			return nil, err
		}
		size := dependentUpdateBatchBytes +
			uint64(len(current.Vecs))*dependentUpdateVectorPtrBytes +
			uint64(len(u.Updates))*(dependentUpdateFramePtrBytes+dependentUpdateVectorPtrBytes)
		if err := budget.AcquireAllocationCapacity(size); err != nil {
			return nil, err
		}
		u.budget, u.charged = budget, size
		u.image = &batch.Batch{Vecs: append([]*vector.Vector(nil), current.Vecs...)}
		u.image.SetRowCount(1)
		u.frames = make([]*colexec.DependentExpressionFrame, len(u.Updates))
		u.values = make([]*vector.Vector, len(u.Updates))
	}
	for u.pc < len(u.Updates) {
		pc := u.pc
		if u.UpdateCols[pc] < 0 || int(u.UpdateCols[pc]) >= len(u.image.Vecs) {
			return nil, moerr.NewInternalError(p.Ctx, "dependent assignment column out of range")
		}
		if u.frames[pc] == nil {
			frame, err := u.Updates[pc].NewFrame(p,
				[]colexec.DependentInput{{Batch: u.image}, {Batch: incoming}}, u.factory, u.alloc)
			if err != nil {
				return nil, err
			}
			u.frames[pc] = frame
			u.pending, err = frame.Task(0)
			return nil, err
		}
		value, err := u.frames[pc].Value(0)
		if err != nil {
			return nil, err
		}
		u.values[pc] = value
		u.image.Vecs[u.UpdateCols[pc]] = value
		u.pc++
	}
	u.consumed = true
	return u.values, nil
}

func (u *SequentialDependentUpdater) TakeContinuation() vm.Continuation {
	pending := u.pending
	u.pending = nil
	return pending
}

func (u *SequentialDependentUpdater) Close() {
	for _, frame := range u.frames {
		if frame != nil {
			frame.Close()
		}
	}
	u.frames, u.values, u.image = nil, nil, nil
	u.pc, u.consumed = 0, false
	if u.pending != nil {
		_ = u.pending.Close(nil)
		u.pending = nil
	}
	if u.budget != nil {
		u.budget.ReleaseAllocationCapacity(u.charged)
		u.budget, u.charged = nil, 0
	}
}
