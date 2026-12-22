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
	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// newValueCall is the execution of value valueIndex (1-based) of
// returnTypes. The other values' results allocate from mp, or from the
// process's pool when mp is nil.
func (ov *overload) newValueCall(returnTypes []types.Type, valueIndex int, mp *mpool.MPool) (*ValueCall, error) {
	if ov.newMultiOp == nil {
		return nil, moerr.NewNotSupportedNoCtx("a function that returns one value has no value to pick")
	}
	if valueIndex < 1 || valueIndex > len(returnTypes) {
		return nil, moerr.NewInternalErrorNoCtxf("value %d of a function that returns %d values", valueIndex, len(returnTypes))
	}
	return &ValueCall{
		newLogic: ov.newMultiOp,
		logic:    ov.newMultiOp(),
		types:    returnTypes,
		pick:     valueIndex - 1,
		results:  make([]vector.FunctionResultWrapper, len(returnTypes)),
		mp:       mp,
	}, nil
}

// GetPlanExecuteMethod is the execution logic of the bound call f: of the
// value it picks, f(x).k, or of the function itself.
func (ov *overload) GetPlanExecuteMethod(f *plan.Function) (
	executeLogicOfOverload,
	executeResetOfOverload,
	executeFreeOfOverload,
	executeRetainedBytesOfOverload,
	error,
) {
	if f.GetValueIndex() == 0 {
		evalFn, resetFn, freeFn, retainedFn := ov.GetExecuteMethod()
		return evalFn, resetFn, freeFn, retainedFn, nil
	}
	v, err := ov.GetValueCall(f, nil)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return v.Eval, v.Reset, v.Free, nil, nil
}

// GetValueCall is the execution logic of the bound value pick f, f(x).k, as
// a ValueCall: its caller can also read the other values each evaluation
// produces, which allocate from mp (nil: the process's pool).
func (ov *overload) GetValueCall(f *plan.Function, mp *mpool.MPool) (*ValueCall, error) {
	if isScriptRoutineCall(f) {
		return scriptValueCall(f, mp)
	}
	returnTypes := make([]types.Type, len(f.ReturnTypes))
	for i, rt := range f.ReturnTypes {
		returnTypes[i] = types.MustTypeFromPlan(*rt)
	}
	return ov.newValueCall(returnTypes, int(f.ValueIndex), mp)
}

// SameValueCall reports whether the value picks a and b can share one
// evaluation: they differ at most in the value they pick. Of a script
// routine call, the picked value's type is not compared.
// A stored call of a script builtin has for arguments the body, a NULL of the
// picked value's type and the routine's arguments; the multi-value logic
// writes each value at its declared type and does not read the NULL, so it
// is not compared.
func SameValueCall(a, b *plan.Function) bool {
	if isScriptRoutineCall(a) || isScriptRoutineCall(b) {
		if !isScriptRoutineCall(a) || !isScriptRoutineCall(b) {
			return false
		}
		ca, cb := *a, *b
		ca.ValueIndex, cb.ValueIndex = 0, 0
		ra, rb := *a.RoutineCall, *b.RoutineCall
		ra.ReturnType, rb.ReturnType = plan.Type{}, plan.Type{}
		ca.RoutineCall, cb.RoutineCall = &ra, &rb
		return proto.Equal(&ca, &cb)
	}
	if len(a.Args) != len(b.Args) || len(a.Args) < 2 {
		return false
	}
	ca, cb := *a, *b
	ca.ValueIndex, cb.ValueIndex = 0, 0
	ca.Args = append(a.Args[:1:1], a.Args[2:]...)
	cb.Args = append(b.Args[:1:1], b.Args[2:]...)
	return proto.Equal(&ca, &cb)
}

// ValueCall is the execution of a value pick f(x).k: each evaluation runs
// the function's multi-value logic once, filling the caller's result with
// value k and a result of its own for each other value.
type ValueCall struct {
	// newLogic makes the logic of a new query; a script routine call keeps
	// its logic, script, across queries.
	newLogic func() executeMultiLogicOfOverload
	logic    executeMultiLogicOfOverload
	script   *scriptCall
	types    []types.Type
	pick     int
	results  []vector.FunctionResultWrapper
	mp       *mpool.MPool
}

// Eval is the execution logic of the value pick: result takes the picked
// value of the length rows, Result(i) the other values.
func (v *ValueCall) Eval(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	for i := range v.results {
		if i == v.pick {
			continue
		}
		if v.results[i] == nil {
			mp := v.mp
			if mp == nil {
				mp = proc.Mp()
			}
			v.results[i] = vector.NewFunctionResultWrapper(v.types[i], mp)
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

// Result is value i (0-based, not the picked one) of the last Eval: read
// only, valid until the next Eval or DetachResult(i).
func (v *ValueCall) Result(i int) *vector.Vector {
	return v.results[i].GetResultVector()
}

// DetachResult hands the result of value i (0-based, not the picked one),
// nil before the first Eval, to the caller, who frees it; the next Eval
// fills a new one.
func (v *ValueCall) DetachResult(i int) vector.FunctionResultWrapper {
	r := v.results[i]
	v.results[i] = nil
	return r
}

// Reset prepares the logic for the next query: like the reset of a
// single-value call, it starts from a new logic, and keeps the results.
func (v *ValueCall) Reset() error {
	if v.script != nil {
		return v.script.reset()
	}
	v.logic = v.newLogic()
	return nil
}

func (v *ValueCall) Free() error {
	for i, r := range v.results {
		if r != nil {
			r.Free()
			v.results[i] = nil
		}
	}
	if v.script != nil {
		return v.script.free()
	}
	return nil
}

func (v *ValueCall) retainedBytes() uint64 {
	if v.script == nil {
		return 0
	}
	return v.script.retainedBytes()
}

// scriptValueCall is the ValueCall of the script routine call f, a value
// pick. The other values allocate from mp (nil: the process's pool).
func scriptValueCall(f *plan.Function, mp *mpool.MPool) (*ValueCall, error) {
	if f.ValueIndex < 1 || int(f.ValueIndex) > len(f.ReturnTypes) {
		return nil, moerr.NewInternalErrorNoCtxf("value %d of a function that returns %d values", f.ValueIndex, len(f.ReturnTypes))
	}
	s, err := newScriptCall(f)
	if err != nil {
		return nil, err
	}
	return &ValueCall{
		logic:   s.evalMulti,
		script:  s,
		types:   s.def.ReturnTypes,
		pick:    int(f.ValueIndex) - 1,
		results: make([]vector.FunctionResultWrapper, len(s.def.ReturnTypes)),
		mp:      mp,
	}, nil
}
