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

package output

import (
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Output)

const (
	stepInValid = iota
	stepCollect
	stepSend
	stepEnd
)

// for the case like `select for update`, need to lock whole batches before send it to next operator
// currently, this is implemented by blocking a output operator below, instead of calling func callBlocking
type container struct {
	currentIdx    int
	blockStep     int
	block         bool
	cachedBatches []*batch.Batch

	// padChar is sql_mode PAD_CHAR_TO_FULL_LENGTH, resolved (padResolved)
	// on the first batch with a RuneX CHAR column, so a query without one
	// never looks it up. Under it a RuneX CHAR column is sent as its padded
	// text: padded is the view batch sent in its place, and paddedVecs the
	// text vectors it owns, which stay valid until the next Call.
	padResolved bool
	padChar     bool
	padded      *batch.Batch
	paddedVecs  []*vector.Vector
}

type Output struct {
	ctr container

	Data interface{}
	Func func(*batch.Batch, *perfcounter.CounterSet) error

	vm.OperatorBase
}

func (output *Output) GetOperatorBase() *vm.OperatorBase {
	return &output.OperatorBase
}

func init() {
	reuse.CreatePool[Output](
		func() *Output {
			return &Output{}
		},
		func(a *Output) {
			*a = Output{}
		},
		reuse.DefaultOptions[Output]().
			WithEnableChecker(),
	)
}

func (output Output) TypeName() string {
	return opName
}

func NewArgument() *Output {
	return reuse.Alloc[Output](nil)
}

func (output *Output) WithData(data interface{}) *Output {
	output.Data = data
	return output
}

func (output *Output) WithFunc(Func func(*batch.Batch, *perfcounter.CounterSet) error) *Output {
	output.Func = Func
	return output
}

// WithBlocck set the output is blocked. If true output will block the current pipeline, and cache
// all input batches. And wait for all the input's batch to be locked before outputting the cached batch
// to the downstream operator.
// E.g. select for update, only we get all lock result, then select can be
// performed, otherwise, if we need retry in RC mode, we may get wrong result.
func (output *Output) WithBlock(block bool) *Output {
	output.ctr.block = block
	return output
}

// Blocking reports whether Output collects its input before sending it.
func (output *Output) Blocking() bool {
	return output.ctr.block
}

func (output *Output) Release() {
	if output != nil {
		reuse.Free[Output](output, nil)
	}
}

func (output *Output) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if !pipelineFailed {
		_ = output.Func(nil, nil)
	}

	output.freePadded(proc)
	output.ctr.padResolved = false
	if output.ctr.block {
		output.ctr.currentIdx = 0
		output.ctr.blockStep = stepCollect
		output.cleanCachedBatch(proc)
	}
}

func (output *Output) Free(proc *process.Process, pipelineFailed bool, err error) {
	output.freePadded(proc)
	output.ctr.padded = nil
	if output.ctr.block {
		output.ctr.currentIdx = -1
		output.ctr.blockStep = stepInValid
		output.cleanCachedBatch(proc)
		output.ctr.cachedBatches = nil
	}
}

func (output *Output) cleanCachedBatch(proc *process.Process) {
	for _, bat := range output.ctr.cachedBatches {
		bat.Clean(proc.Mp())
	}
	output.ctr.cachedBatches = output.ctr.cachedBatches[:0]
}

func (output *Output) freePadded(proc *process.Process) {
	for _, vec := range output.ctr.paddedVecs {
		vec.Free(proc.Mp())
	}
	output.ctr.paddedVecs = output.ctr.paddedVecs[:0]
}
