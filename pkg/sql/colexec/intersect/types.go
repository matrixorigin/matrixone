// Copyright 2022 Matrix Origin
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

package intersect

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Intersect)

const (
	build = iota
	probe
	end
)

type Intersect struct {
	colexec.SetOperationAllocation
	ctr      container
	KeyExprs []*plan.Expr
	// SharedProbe prevents one owner from cancelling a producer used by its peers.
	SharedProbe bool

	vm.OperatorBase
}

func (intersect *Intersect) GetOperatorBase() *vm.OperatorBase {
	return &intersect.OperatorBase
}

func init() {
	reuse.CreatePool[Intersect](
		func() *Intersect {
			return &Intersect{}
		},
		func(a *Intersect) {
			*a = Intersect{}
		},
		reuse.DefaultOptions[Intersect]().
			WithEnableChecker(),
	)
}

func (intersect Intersect) TypeName() string {
	return opName
}

func NewArgument() *Intersect {
	return reuse.Alloc[Intersect](nil)
}

func (intersect *Intersect) Release() {
	if intersect != nil {
		reuse.Free[Intersect](intersect, nil)
	}
}

type container struct {

	// operator state
	state int

	// unmatched records whether a build-side key has already been emitted.
	// INTERSECT has set semantics, so one boolean per key is sufficient.
	unmatched      []bool
	unmatchedCount int

	// Hash table for checking duplicate data
	hashTable *hashmap.StrHashMap
	iterator  hashmap.Iterator

	// Result batch of intersec column execute operator
	buf *batch.Batch

	keyEvaluator colexec.SetOperationKeyEvaluator
}

func (intersect *Intersect) Reset(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &intersect.ctr
	ctr.state = build
	// Account-bound batches and key evaluators cannot survive EXECUTE reset.
	if intersect.HasAllocationAccount() {
		intersect.Free(proc, pipelineFailed, err)
		return
	}
	ctr.cleanHashMap()
	ctr.keyEvaluator.Reset()
	if cap(ctr.unmatched) > 0 {
		mpool.FreeSlice(proc.Mp(), ctr.unmatched)
	}
	ctr.unmatched = nil
	ctr.unmatchedCount = 0
	if ctr.buf != nil {
		ctr.buf.CleanOnlyData()
	}
}

func (intersect *Intersect) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &intersect.ctr
	ctr.cleanHashMap()
	ctr.keyEvaluator.Free()
	if cap(ctr.unmatched) > 0 {
		mpool.FreeSlice(proc.Mp(), ctr.unmatched)
	}
	ctr.unmatched = nil
	ctr.unmatchedCount = 0
	if ctr.buf != nil {
		intersect.CleanBatch(proc, ctr.buf)
		ctr.buf = nil
	}
	intersect.FreeMetadata()
}

func (ctr *container) cleanHashMap() {
	hashmap.IteratorClearOwner(ctr.iterator)
	ctr.iterator = nil
	if ctr.hashTable != nil {
		ctr.hashTable.Free()
		ctr.hashTable = nil
	}
}
