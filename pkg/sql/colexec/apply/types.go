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
