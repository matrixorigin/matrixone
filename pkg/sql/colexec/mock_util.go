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

package colexec

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(MockOperator)

type MockOperator struct {
	vm.OperatorBase

	batchs             []*batch.Batch
	current            int
	batchCallback      func(int)
	endCallback        func()
	endCallbackInvoked bool
}

func (op *MockOperator) GetOperatorBase() *vm.OperatorBase {
	return &op.OperatorBase
}

func NewMockOperator() *MockOperator {
	mockOp := &MockOperator{}
	mockOp.OpAnalyzer = process.NewAnalyzer(0, false, false, "mock_op")
	return mockOp
}

func (op *MockOperator) ResetBatchs() {
	op.batchs = nil
}

func (op *MockOperator) WithBatchs(batchs []*batch.Batch) *MockOperator {
	op.batchs = append(op.batchs, batchs...)
	return op
}

func (op *MockOperator) WithEndOfDataCallback(callback func()) *MockOperator {
	op.endCallback = callback
	op.endCallbackInvoked = false
	return op
}

func (op *MockOperator) WithBatchCallback(callback func(int)) *MockOperator {
	op.batchCallback = callback
	return op
}

func (op *MockOperator) GetBatchs() []*batch.Batch {
	return op.batchs
}

func (op *MockOperator) Release() {
}

func (op *MockOperator) Reset(proc *process.Process, pipelineFailed bool, err error) {
	for i := range op.batchs {
		if op.batchs[i] != nil && op.batchs[i] != batch.EmptyBatch {
			op.batchs[i].CleanOnlyData()
		}
	}
	op.current = 0
	op.endCallbackInvoked = false
}

func (op *MockOperator) Free(proc *process.Process, pipelineFailed bool, err error) {
	for i := range op.batchs {
		if op.batchs[i] != nil && op.batchs[i] != batch.EmptyBatch {
			// The mock does not own a pool: each test vector is freed with
			// the pool it was created with.
			for j, vec := range op.batchs[i].Vecs {
				if vec != nil {
					vec.Free(vec.MPool())
					op.batchs[i].Vecs[j] = nil
				}
			}
			op.batchs[i].Clean(nil)
		}
	}
	op.batchs = nil
	op.current = 0
	op.batchCallback = nil
	op.endCallback = nil
	op.endCallbackInvoked = false
}

func (op *MockOperator) String(buf *bytes.Buffer) {
	buf.WriteString(": mock")
}

func (op *MockOperator) OpType() vm.OpType {
	return vm.Mock
}

func (op *MockOperator) Prepare(proc *process.Process) (err error) {
	return nil
}

func (op *MockOperator) Call(proc *process.Process) (vm.CallResult, error) {
	result := vm.NewCallResult()
	if op.current >= len(op.batchs) {
		result.Status = vm.ExecStop
		if op.endCallback != nil && !op.endCallbackInvoked {
			op.endCallbackInvoked = true
			op.endCallback()
		}
		return result, nil
	}
	batchIndex := op.current
	result.Batch = op.batchs[batchIndex]
	op.current = op.current + 1
	if op.batchCallback != nil {
		op.batchCallback(batchIndex)
	}
	return result, nil
}

// FreeMockChildren frees the batches of op's MockOperator children. Operators
// never free their children, so tests release their mock inputs with it.
func FreeMockChildren(op vm.Operator) {
	if op == nil {
		return
	}
	base := op.GetOperatorBase()
	for i := 0; i < base.NumChildren(); i++ {
		if mock, ok := base.GetChildren(i).(*MockOperator); ok {
			mock.Free(nil, false, nil)
		}
	}
}
