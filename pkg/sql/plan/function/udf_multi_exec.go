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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GetValueExecuteMethod is the execution logic of f(x).k: the function's
// multi-value logic fills a result for each of its values, and the caller's
// result is value valueIndex (1-based) of returnTypes. The results of the
// other values are kept across calls and released by the free logic.
func (ov *overload) GetValueExecuteMethod(returnTypes []types.Type, valueIndex int) (
	executeLogicOfOverload,
	executeResetOfOverload,
	executeFreeOfOverload,
	executeRetainedBytesOfOverload,
	error,
) {
	if ov.newMultiOp == nil {
		return nil, nil, nil, nil, moerr.NewNotSupportedNoCtx("a function that returns one value has no value to pick")
	}
	if valueIndex < 1 || valueIndex > len(returnTypes) {
		return nil, nil, nil, nil, moerr.NewInternalErrorNoCtxf("value %d of a function that returns %d values", valueIndex, len(returnTypes))
	}
	v := &valueOfMultiOp{
		logic:   ov.newMultiOp(),
		types:   returnTypes,
		pick:    valueIndex - 1,
		results: make([]vector.FunctionResultWrapper, len(returnTypes)),
	}
	return v.eval, nil, v.free, nil, nil
}

type valueOfMultiOp struct {
	logic   executeMultiLogicOfOverload
	types   []types.Type
	pick    int
	results []vector.FunctionResultWrapper
}

func (v *valueOfMultiOp) eval(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	for i := range v.results {
		if i == v.pick {
			continue
		}
		if v.results[i] == nil {
			v.results[i] = vector.NewFunctionResultWrapper(v.types[i], proc.Mp())
		}
		if err := v.results[i].PreExtendAndReset(length); err != nil {
			return err
		}
	}
	v.results[v.pick] = result
	err := v.logic(parameters, v.results, proc, length)
	v.results[v.pick] = nil
	return err
}

func (v *valueOfMultiOp) free() error {
	for i, r := range v.results {
		if r != nil {
			r.Free()
			v.results[i] = nil
		}
	}
	return nil
}
