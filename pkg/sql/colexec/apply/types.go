// Copyright 2024 Matrix Origin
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

package apply

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Apply)

const (
	Build = iota
	Probe
	End
)

const (
	CROSS = iota
	OUTER
)

type container struct {
	rbat  *batch.Batch
	inbat *batch.Batch

	batIdx              int
	tfFinish            bool
	tfNull              bool
	preserveSourceBatch bool
	sels                []int64
	conditionExecutors  []colexec.ExpressionExecutor
	conditionColumns    []conditionColumn
	conditionLeft       *batch.Batch
	conditionRowBound   bool

	// batchSource is the source when it starts a whole left batch at once.
	// batchLive: its invocations for inbat have not all ended. matched[i]
	// says left row i produced a row (OUTER), leftRows is the left row of
	// each output row, and conditionGather the ON columns gathered by it.
	batchSource     BatchAppliedSource
	batchLive       bool
	matched         []bool
	leftRows        []int64
	conditionGather *batch.Batch
}

type conditionColumn struct {
	pos int32
	set func(*vector.Vector, *vector.Vector, int64, int) error
}

type Apply struct {
	ctr        container
	Conditions []*plan.Expr
	ApplyType  int
	Result     []colexec.ResultPos
	Typs       []types.Type

	TableFunction   *table_function.TableFunction
	IndexSearchScan *plan.IndexSearchScan
	VectorAttrs     []string
	// MembershipSpec is the membership runtime filter of IndexSearchScan, built on this
	// CN; every provider row's search applies it.
	MembershipSpec *plan.RuntimeFilterSpec
	// TxnOffset is the statement boundary used by correlated vector scans.
	// APPLY must preserve it across every provider row and remote generation.
	TxnOffset int
	Source    AppliedSource
	vm.OperatorBase
}

// AppliedSource is a parameterized row source evaluated once per left input
// row. Table functions and correlated vector-index scans share this lifecycle;
// APPLY owns the generation boundary and guarantees EndRow before StartRow.
type AppliedSource interface {
	ApplyPrepare(*process.Process) error
	ApplyArgsEval(*batch.Batch, *process.Process) error
	ApplyStart(int, *process.Process, process.Analyzer) error
	ApplyCall(*process.Process) (vm.CallResult, error)
	ApplyEnd(*process.Process) error
	Reset(*process.Process, bool, error)
	Free(*process.Process, bool, error)
}

// BatchAppliedSource is an AppliedSource that can start an invocation for
// every row of a left batch at once, after ApplyArgsEval. ApplyBatchCall
// returns the next output rows with the left row of each, valid until the
// next call; a nil batch means every invocation has ended. ApplyBatch says
// whether the prepared source supports it.
type BatchAppliedSource interface {
	AppliedSource
	ApplyBatch() bool
	ApplyBatchStart(*batch.Batch, *process.Process) error
	ApplyBatchCall(*process.Process) (*batch.Batch, []int64, error)
}

func (apply *Apply) GetOperatorBase() *vm.OperatorBase {
	return &apply.OperatorBase
}

func init() {
	reuse.CreatePool[Apply](
		func() *Apply {
			return &Apply{}
		},
		func(a *Apply) {
			*a = Apply{}
		},
		reuse.DefaultOptions[Apply]().
			WithEnableChecker(),
	)
}

func (apply Apply) TypeName() string {
	return opName
}

func NewArgument() *Apply {
	return reuse.Alloc[Apply](nil)
}

func (apply *Apply) Release() {
	if apply != nil {
		if apply.TableFunction != nil {
			reuse.Free[table_function.TableFunction](apply.TableFunction, nil)
		}
		reuse.Free[Apply](apply, nil)
	}
}

func (apply *Apply) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if apply == nil {
		return
	}
	ctr := &apply.ctr

	ctr.inbat = nil
	ctr.conditionRowBound = false
	ctr.batchLive = false
	for _, exec := range ctr.conditionExecutors {
		exec.ResetForNextQuery()
	}
	if apply.Source != nil {
		apply.Source.Reset(proc, pipelineFailed, err)
	} else if apply.TableFunction != nil {
		apply.TableFunction.Reset(proc, pipelineFailed, err)
	}
}

func (apply *Apply) Free(proc *process.Process, pipelineFailed bool, err error) {
	if apply == nil {
		return
	}
	ctr := &apply.ctr

	ctr.cleanBatch(proc.Mp())
	ctr.sels = nil
	for _, exec := range ctr.conditionExecutors {
		exec.Free()
	}
	ctr.conditionExecutors = nil
	ctr.conditionColumns = nil
	if ctr.conditionLeft != nil {
		ctr.conditionLeft.Clean(proc.Mp())
		ctr.conditionLeft = nil
	}
	if ctr.conditionGather != nil {
		ctr.conditionGather.Clean(proc.Mp())
		ctr.conditionGather = nil
	}
	ctr.batchSource, ctr.matched, ctr.leftRows = nil, nil, nil

	if apply.Source != nil {
		apply.Source.Free(proc, pipelineFailed, err)
	} else if apply.TableFunction != nil {
		apply.TableFunction.Free(proc, pipelineFailed, err)
	}
}

func (ctr *container) cleanBatch(mp *mpool.MPool) {
	if ctr.rbat != nil {
		ctr.rbat.Clean(mp)
		ctr.rbat = nil
	}
}
