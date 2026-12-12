// Copyright 2021 Matrix Origin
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

package window

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Window)

const (
	receive = iota
	eval
	done
	receiveAll
)

type container struct {
	status        int
	ordinalStart  int // Only the suffix of ordinalOutput belongs to the window.
	ordinalOutput *batch.Batch
	ordinalCount  int64

	bat     *batch.Batch
	batAggs []aggexec.AggFuncExec

	desc      []bool
	nullsLast []bool
	orderVecs []colexec.ExprEvalVector
	sels      []int64

	ps      []int64 // index of partition by
	os      []int64 // Sorted partitions
	aggVecs []colexec.ExprEvalVector

	vec  *vector.Vector
	rBat *batch.Batch

	runtimeFrames []*plan.FrameClause
}

type Window struct {
	ctr               container
	ordinalAccount    *mpool.AllocationAccount
	ordinalAllocation *vector.AllocationAccountSelection
	WinSpecList       []*plan.Expr
	// sort and partition
	Fs []*plan.OrderBySpec
	// agg func
	Aggs []aggexec.AggFuncExecExpression

	vm.OperatorBase
}

func (window *Window) GetOperatorBase() *vm.OperatorBase {
	return &window.OperatorBase
}

func init() {
	reuse.CreatePool[Window](
		func() *Window {
			return &Window{}
		},
		func(a *Window) {
			*a = Window{}
		},
		reuse.DefaultOptions[Window]().
			WithEnableChecker(),
	)
}

func (window Window) TypeName() string {
	return opName
}

func NewArgument() *Window {
	return reuse.Alloc[Window](nil)
}

func (window *Window) Release() {
	if window != nil {
		reuse.Free[Window](window, nil)
	}
}

func (window *Window) Reset(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &window.ctr
	ctr.clearRowNumber(proc)

	ctr.resetParam()
	if ctr.rBat != nil {
		// The result wrapper borrows input vectors and ctr.vec. Detach aliases;
		// their owners below release the backing after the consumer finishes.
		clear(ctr.rBat.Vecs)
		ctr.rBat.SetRowCount(0)
	}
	ctr.resetVectors()
	// Release aggregators here too: on an error exit from Call the normal
	// freeAggFun() at the end of the eval loop is skipped, so batAggs would
	// otherwise keep their accumulated state (e.g. json payloads, distinct
	// hashes) in the mpool until the next reuse.
	ctr.freeAggFun()
	if ctr.hasAccountedBufferedData() {
		// Accounted backing belongs to this execution, including copies that
		// inherited a child's selection. It cannot survive prepared Reset.
		ctr.freeBatch(proc.Mp())
		ctr.freeVector(proc.Mp())
	} else if ctr.bat != nil {
		ctr.bat.CleanOnlyData()
	}
	// It needs to free, because the result of agg eval is not reuse the vector
	if ctr.vec != nil {
		ctr.vec.Free(proc.Mp())
		ctr.vec = nil
	}
}

func (window *Window) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &window.ctr

	ctr.runtimeFrames = nil
	ctr.clearRowNumber(proc)
	// Free aggregators before the batch so an error exit from Call (which skips
	// the normal freeAggFun()) does not leak their mpool-held state.
	ctr.freeAggFun()
	ctr.freeBatch(proc.Mp())
	ctr.freeExes()
	ctr.freeVector(proc.Mp())
	ctr.rBat = nil
}

func (window *Window) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (ctr *container) resetParam() {
	ctr.status = receive
	ctr.desc = nil
	ctr.nullsLast = nil
	ctr.sels = nil
	ctr.ps = nil
	ctr.os = nil
	ctr.runtimeFrames = nil
}

func (ctr *container) resetVectors() {
	for i := range ctr.orderVecs {
		ctr.orderVecs[i].ResetForNextQuery()
	}

	for i := range ctr.aggVecs {
		ctr.aggVecs[i].ResetForNextQuery()
	}
}

func (ctr *container) freeBatch(mp *mpool.MPool) {
	if ctr.bat != nil {
		ctr.bat.Clean(mp)
		ctr.bat = nil
	}
}

func (ctr *container) freeAggFun() {
	for i, a := range ctr.batAggs {
		if a != nil {
			a.Free()
			ctr.batAggs[i] = nil
		}
	}
	ctr.batAggs = nil
}

func (ctr *container) freeExes() {
	for i := range ctr.orderVecs {
		ctr.orderVecs[i].Free()
	}

	for i := range ctr.aggVecs {
		ctr.aggVecs[i].Free()
	}
}

func (ctr *container) freeVector(mp *mpool.MPool) {
	for _, e := range ctr.orderVecs {
		for j, vec := range e.Vec {
			if vec != nil {
				vec.Free(mp)
				e.Vec[j] = nil
			}
		}
	}

	for _, e := range ctr.aggVecs {
		for j, vec := range e.Vec {
			if vec != nil {
				vec.Free(mp)
				e.Vec[j] = nil
			}
		}
	}

	if ctr.vec != nil {
		ctr.vec.Free(mp)
		ctr.vec = nil
	}
}

func (ctr *container) hasAccountedBufferedData() bool {
	if ctr.bat.HasAllocationAccount() {
		return true
	}
	for _, e := range ctr.orderVecs {
		for _, vec := range e.Vec {
			if vec != nil && vec.AllocationAccountSelection() != nil {
				return true
			}
		}
	}
	for _, e := range ctr.aggVecs {
		for _, vec := range e.Vec {
			if vec != nil && vec.AllocationAccountSelection() != nil {
				return true
			}
		}
	}
	return false
}
